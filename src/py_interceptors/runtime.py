from __future__ import annotations

import asyncio
import contextvars
import itertools
import os
import threading
import time
import warnings
from collections.abc import (
    AsyncIterable,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterable,
    Iterator,
    Mapping,
)
from concurrent.futures import Executor, Future, ThreadPoolExecutor
from concurrent.futures import wait as wait_for_futures
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from inspect import isawaitable, iscoroutine
from types import TracebackType
from typing import Any, NamedTuple, Self, cast

from py_interceptors.chains import BoundInterceptor, Chain, StreamChain
from py_interceptors.errors import ExecutionError, PlacementWarning, ValidationError
from py_interceptors.interceptors import Interceptor, StreamInterceptor
from py_interceptors.plan import CompiledPlan
from py_interceptors.policies import (
    AsyncPolicy,
    Policy,
    ThreadPolicy,
    ThreadPoolPolicy,
)
from py_interceptors.types import TypeSpec, _matches, _type_name
from py_interceptors.validation import (
    _async_reason,
    _is_async_callable,
    _overrides,
    _placement_warnings,
    _stays_on,
    _validate_chain,
    resolve_step_dependencies,
)

type PolicyKey = tuple[type[object], str | None]
type _CompileCacheKey = tuple[int, TypeSpec | None]
type _Step = Interceptor[Any, Any] | StreamInterceptor[Any, Any, Any, Any]
type _Node = Chain[Any, Any] | StreamChain[Any, Any, Any, Any]

_DEFAULT_PORTAL = "py-interceptors-default"
_PACKAGE_DIR = os.path.dirname(__file__)


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    """
    What an observer receives after every stage: what ran, where, and for how long.

    ``error`` is what the stage raised, or ``None``. For a cancelled stage that's a
    ``CancelledError``. The values that flow through the chain are never in here.
    """

    execution_id: int
    chain: str
    path: tuple[str, ...]
    stage: str
    step: str
    policy: str | None
    thread: str
    elapsed_ms: float
    error: BaseException | None = None


type Observer = Callable[[ExecutionEvent], None]


# --------------------------------------------------------------------------
# What a run does: the flows below yield requests, a driver performs them
# --------------------------------------------------------------------------


@dataclass(slots=True)
class _Stage:
    """A request to call one method of one step."""

    name: str
    step: _Step
    args: tuple[Any, ...] = ()
    began: bool = False

    @property
    def method(self) -> Callable[..., object]:
        return cast(Callable[..., object], getattr(self.step, self.name))

    @property
    def step_name(self) -> str:
        return self.step.name or type(self.step).__name__

    def call(self) -> object:
        """Call the method, once, and let go of what it was given."""
        try:
            return self.method(*self.args)
        finally:
            self.args = ()


class _Nested(NamedTuple):
    """A request to run a nested chain or stream chain."""

    node: _Node
    payload: Any


class _FanOut(NamedTuple):
    """A request to run ``processor`` once per item."""

    processor: Chain[Any, Any]
    items: list[Any]


class _Outcome(NamedTuple):
    """How a request ended. ``value`` is meaningful only without an ``error``."""

    value: Any
    error: BaseException | None = None

    def unwrap(self) -> Any:
        try:
            if self.error is not None:
                raise self.error
            return self.value
        finally:
            del self


type _Flow = Generator[_Stage | _Nested | _FanOut, _Outcome, _Outcome]


@dataclass(frozen=True, slots=True)
class _Scope:
    """
    Where in a run some work is, handed down explicitly.

    WHY not context variables: they follow user code into a nested ``run_*``
    call or ``asyncio.to_thread``, which would then inherit this run's
    provided values and placement.
    """

    execution_id: int
    # run_sync: nothing may be awaited, not even on a worker thread.
    sync_only: bool
    path: tuple[str, ...] = ()
    provides: tuple[Mapping[str, object], ...] = ()
    policy: Policy | None = None
    # The context the stages run in when they are sent to the policy's thread
    # one by one; None when they run right here.
    context: contextvars.Context | None = None
    # Set to stop work on a worker thread before its next stage.
    stop: threading.Event | None = None

    def enter(self, node: _Node) -> _Scope:
        provides = self.provides
        if isinstance(node, Chain) and node.provides:
            provides = (dict(node.provides), *provides)
        return replace(
            self,
            path=(*self.path, node.name),
            provides=provides,
            policy=node.policy or self.policy,
        )

    def fork_context(self) -> contextvars.Context:
        if self.context is None:
            return contextvars.copy_context()
        return self.context.copy()


# --------------------------------------------------------------------------
# Work on other threads
#
# WHY the ``finally: del`` here and in the drivers: an exception refers to every
# frame it passed through, and to their callers. If one of those refers back to
# the exception, all the payloads in them stay in memory until the garbage
# collector runs.
# --------------------------------------------------------------------------


@dataclass(slots=True)
class _Hold:
    """A worker that is busy until the stage it runs, and all it awaits, ends."""

    executor: Executor
    active: bool = True


# Follows user code on purpose, unlike _Scope: it is how a nested run_* call
# finds out that a worker it needs is waiting for that very call.
_HOLDS: contextvars.ContextVar[tuple[_Hold, ...]] = contextvars.ContextVar(
    "py_interceptors_holds", default=()
)


@contextmanager
def _holding(executor: Executor) -> Iterator[None]:
    hold = _Hold(executor)
    token = _HOLDS.set((*_HOLDS.get(), hold))
    try:
        yield
    finally:
        hold.active = False
        _HOLDS.reset(token)


@dataclass(frozen=True, slots=True)
class _Work:
    """
    Something running on another thread.

    ``future`` settles only once the work has really stopped, and both ways of
    waiting hold on until then, so whatever unwinds next never overlaps it.
    ``cancel`` is None for work that must not be interrupted.
    """

    future: Future[Any]
    cancel: Callable[[], object] | None

    def join(self) -> Any:
        try:
            return self.future.result()
        except BaseException:
            if not self.future.done():  # interrupted, e.g. by KeyboardInterrupt
                if self.cancel is not None:
                    self.cancel()
                with suppress(Exception):
                    self.future.exception()
            raise
        finally:
            del self

    async def settle(self) -> Any:
        try:
            return await _settle(asyncio.wrap_future(self.future), self.cancel)
        finally:
            del self


async def _settle(
    waiter: asyncio.Future[Any], cancel: Callable[[], object] | None
) -> Any:
    """Await ``waiter``; if cancelled meanwhile, let it stop before raising."""

    interrupted: asyncio.CancelledError | None = None
    while not waiter.done():
        try:
            await asyncio.wait((waiter,))
        except asyncio.CancelledError as err:
            if interrupted is None and cancel is not None:
                cancel()
            # Without the frames of asyncio.wait: on 3.14 they refer to this task.
            interrupted = err.with_traceback(None)
    try:
        if interrupted is None:
            return waiter.result()
        if not waiter.cancelled():
            waiter.exception()  # mark as retrieved
        raise interrupted
    finally:
        del waiter, cancel, interrupted


class _AsyncPortalRunner:
    """An event loop on its own thread."""

    def __init__(self, name: str, on_start: Callable[[], object]) -> None:
        self.name = name
        self._on_start = on_start
        self._loop = asyncio.new_event_loop()
        self._lock = threading.Lock()
        self._closing = False
        # Submitted tasks, mapped to whether shutdown may cancel them.
        self._tasks: dict[asyncio.Task[Any], bool] = {}
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def submit(
        self,
        work: Coroutine[Any, Any, Any],
        context: contextvars.Context,
        *,
        cancellable: bool = True,
    ) -> _Work:
        future: Future[Any] = Future()
        tasks: list[asyncio.Task[Any]] = []

        def finish(task: asyncio.Task[Any]) -> None:
            del self._tasks[task]
            if task.cancelled():
                future.cancel()
            elif (err := task.exception()) is not None:
                future.set_exception(err)
            else:
                future.set_result(task.result())

        def start() -> None:
            task = self._loop.create_task(work, context=context)
            tasks.append(task)
            self._tasks[task] = cancellable
            task.add_done_callback(finish)

        def cancel() -> None:
            # Runs after start(): the loop calls both in submission order.
            with suppress(RuntimeError):  # the loop has closed, so work is done
                self._loop.call_soon_threadsafe(lambda: tasks[0].cancel())

        with self._lock:
            if self._closing:
                work.close()
                raise ExecutionError(f"Event loop {self.name!r} has been shut down")
            self._loop.call_soon_threadsafe(start)
        return _Work(future, cancel if cancellable else None)

    def shutdown(self, wait: bool) -> None:
        with self._lock:
            if not self._closing:
                self._closing = True
                self._loop.call_soon_threadsafe(self._loop.stop)
        if wait and threading.current_thread() is not self._thread:
            self._thread.join()

    def _run(self) -> None:
        loop = self._loop
        asyncio.set_event_loop(loop)
        self._on_start()
        try:
            loop.run_forever()
        finally:
            # Submitted work first, so that it can still clean up on this loop.
            for task, cancellable in self._tasks.items():
                if cancellable:
                    task.cancel()
            if self._tasks:
                loop.run_until_complete(asyncio.wait(tuple(self._tasks)))
            leftover = asyncio.all_tasks(loop)
            for task in leftover:
                task.cancel()
            if leftover:
                loop.run_until_complete(
                    asyncio.gather(*leftover, return_exceptions=True)
                )
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()


@dataclass(slots=True)
class Runtime:
    """
    Checks your chains, runs them, and owns the threads that they run on.

    You'll usually have one per application, and one per test. Use it in a ``with``
    block, or an ``async with`` block, so that the threads are stopped at the end.

    With ``check_types=True``, we check every value that a step receives and returns
    against the types that it declares. It's off by default because it adds work to
    every stage. Turn it on in your tests, and while you're trying things out.

    Example:
        >>> from py_interceptors import Interceptor, Runtime, chain
        >>>
        >>> class Increment(Interceptor[int, int]):
        ...     input_type = int
        ...     output_type = int
        ...
        ...     def enter(self, ctx: int) -> int:
        ...         return ctx + 1
        ...
        >>> workflow = chain("increment").use(Increment).build()
        >>> with Runtime() as runtime:
        ...     result = runtime.run_sync(workflow, 41)
        >>> result
        42
    """

    check_types: bool = field(default=False, kw_only=True)
    _executors: dict[PolicyKey, ThreadPoolExecutor] = field(
        default_factory=dict,
        init=False,
        repr=False,
    )
    _async_portals: dict[str, _AsyncPortalRunner] = field(
        default_factory=dict,
        init=False,
        repr=False,
    )
    _compiled_plans: dict[_CompileCacheKey, CompiledPlan[Any, Any]] = field(
        default_factory=dict,
        init=False,
        repr=False,
    )
    # Guards the plan cache and the lazy creation of executors and portals.
    _lock: threading.Lock = field(
        default_factory=threading.Lock,
        init=False,
        repr=False,
    )
    _observers: list[Observer] = field(default_factory=list, init=False, repr=False)
    _execution_ids: Iterator[int] = field(
        default_factory=lambda: itertools.count(1),
        init=False,
        repr=False,
    )
    # ``key`` is set on every thread this runtime owns: the policy it belongs to.
    _thread_state: threading.local = field(
        default_factory=threading.local,
        init=False,
        repr=False,
    )

    def add_observer(self, observer: Observer) -> Self:
        """Call ``observer`` after every stage. Returns this runtime."""
        self._observers.append(observer)
        return self

    async def shutdown_async(self, wait: bool = True) -> None:
        """Do what ``shutdown`` does, without blocking your event loop."""
        await asyncio.to_thread(self.shutdown, wait)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.shutdown()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.shutdown_async()

    def compile[TIn, TOut](
        self,
        chain: Chain[TIn, TOut],
        *,
        initial: TypeSpec | None = None,
    ) -> CompiledPlan[TIn, TOut]:
        """
        Check ``chain`` without running it, and return a plan that you can run.

        ``initial`` is the type that you're going to pass in. The ``run_*`` methods
        do this for you, so the reason to call it yourself is to find out about
        problems when your application starts.
        """
        if not isinstance(chain, Chain):
            raise ValidationError(
                f"Runtime expects a Chain but received {type(chain).__name__}; "
                "wrap a StreamChain in chain(...).use(stage).build()"
            )
        cache_key: _CompileCacheKey = (id(chain), initial)
        with self._lock:
            cached = self._compiled_plans.get(cache_key)
            if cached is not None:
                return cast(CompiledPlan[TIn, TOut], cached)

            final_output = _validate_chain(chain, initial)
            for message in _placement_warnings(chain, None, ()):
                warnings.warn(
                    message, PlacementWarning, skip_file_prefixes=(_PACKAGE_DIR,)
                )
            compiled = CompiledPlan(
                runtime=self,
                root=chain,
                input_spec=initial if initial is not None else chain.input_spec,
                output_spec=final_output,
                is_async=_async_reason(chain) is not None,
            )
            self._compiled_plans[cache_key] = compiled
            return compiled

    async def run_async[TIn, TOut](self, chain: Chain[TIn, TOut], payload: TIn) -> TOut:
        """Run any ``chain`` from async code. Async steps run on your event loop."""
        plan = self.compile(chain, initial=type(payload))
        return await plan.run_async(payload)

    def run_sync[TIn, TOut](self, chain: Chain[TIn, TOut], payload: TIn) -> TOut:
        """Run a ``chain`` that has no async steps, and wait for the result."""
        plan = self.compile(chain, initial=type(payload))
        return plan.run_sync(payload)

    def run_blocking[TIn, TOut](
        self,
        chain: Chain[TIn, TOut],
        payload: TIn,
    ) -> TOut:
        """
        Run any ``chain`` from sync code, like a CLI command or a ``def`` route.

        We run it on an event loop of our own, and your thread waits for the result.
        If you call this from a step that's already on a thread or a pool, a sync
        chain with that same policy runs right where you are.

        This raises an ``ExecutionError`` on a thread that's already running an event
        loop. Use ``await runtime.run_async(...)`` there.
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise ExecutionError(
                "run_blocking cannot be called from inside a running event loop; "
                "use run_async instead"
            )

        plan = self.compile(chain, initial=type(payload))
        policy = chain.policy
        if (
            isinstance(policy, ThreadPolicy | ThreadPoolPolicy)
            and not plan.is_async
            and self._is_current_policy(policy)
        ):
            # WHY not wait for another worker: this call occupies one already,
            # and if every worker of the pool did the same, none would come free.
            self._executor(policy)  # raises if the pool has another size
            plan._validate_payload(payload)
            scope = self._new_scope(sync_only=False)
            context = contextvars.copy_context()
            return cast(TOut, context.run(self._run_node_sync, chain, payload, scope))

        portal = self._portal(_DEFAULT_PORTAL)
        context = contextvars.copy_context()
        return cast(TOut, portal.submit(plan.run_async(payload), context).join())

    def get_executor(self, policy: ThreadPolicy | ThreadPoolPolicy) -> Executor:
        """
        Return the executor behind a thread policy.

        Use it to put something on that thread or pool yourself. The runtime still
        owns it, so please don't shut it down.
        """
        return self._executor(policy)

    def _executor(self, policy: ThreadPolicy | ThreadPoolPolicy) -> ThreadPoolExecutor:
        key = self._policy_key(policy)
        workers = policy.workers if isinstance(policy, ThreadPoolPolicy) else 1
        with self._lock:
            executor = self._executors.get(key)
            if executor is None:
                executor = ThreadPoolExecutor(
                    max_workers=workers,
                    thread_name_prefix=policy.name,
                    # Not a method: a worker's reference to this runtime would
                    # keep both alive for good.
                    initializer=setattr,
                    initargs=(self._thread_state, "key", key),
                )
                self._executors[key] = executor
            elif executor._max_workers != workers:
                raise ExecutionError(
                    f"ThreadPoolPolicy {policy.name!r} already exists with "
                    f"workers={executor._max_workers}; got workers={workers}"
                )
            return executor

    def get_async_portal(self, policy: AsyncPolicy) -> _AsyncPortalRunner:
        """Return the event loop thread behind an isolated ``AsyncPolicy``."""
        if policy.name is None:
            raise ExecutionError("Isolated AsyncPolicy requires a named portal")
        return self._portal(policy.name)

    def _portal(self, name: str) -> _AsyncPortalRunner:
        with self._lock:
            portal = self._async_portals.get(name)
            if portal is None:
                key = (AsyncPolicy, name)
                portal = _AsyncPortalRunner(
                    name, lambda: setattr(self._thread_state, "key", key)
                )
                self._async_portals[name] = portal
            return portal

    def shutdown(self, wait: bool = True) -> None:
        """
        Stop the threads and event loops. Leaving a ``with`` block does this for you.

        A run that's still going through ``run_blocking`` or an isolated loop is
        cancelled. With ``wait=True``, it finishes its cleanup first.
        """
        # The loop that run_blocking drives chains on goes first: unwinding
        # them still needs the other loops and the thread lanes.
        for portal in sorted(
            self._async_portals.values(), key=lambda p: p.name != _DEFAULT_PORTAL
        ):
            portal.shutdown(wait=wait)
        for executor in self._executors.values():
            executor.shutdown(wait=wait)
        self._async_portals.clear()
        self._executors.clear()
        with self._lock:
            self._compiled_plans.clear()

    # ----------------------------------------------------------------------
    # Flows: the order of stages, shared by sync and async runs
    # ----------------------------------------------------------------------

    def _flow(self, node: _Node, payload: Any, scope: _Scope) -> _Flow:
        if isinstance(node, Chain):
            return self._chain_flow(node, payload, scope)
        return self._stream_flow(node, payload, scope)

    def _chain_flow(self, chain: Chain[Any, Any], payload: Any, scope: _Scope) -> _Flow:
        current = payload
        source: _Stage | None = None  # the stage that returned ``current``
        failure: BaseException | None = None
        started: list[tuple[Interceptor[Any, Any], bool]] = []

        for item in chain.items:
            if isinstance(item, Chain | StreamChain):
                stage = None
                result = yield _Nested(item, current)
            else:
                try:
                    step = self._new_step(item, scope)
                except Exception as err:
                    failure = err
                    break
                stage = _Stage("enter", step, (current,))
                result = yield stage
                if stage.began:
                    started.append((step, result.error is None))
            if result.error is not None:
                failure = result.error
                break
            current, source = result.value, stage

        for step, entered in reversed(started):
            # Anything that is not an Exception, such as a cancellation, is not
            # for leave or error to see: only cleanup runs.
            if entered and (failure is None or isinstance(failure, Exception)):
                if failure is None:
                    stage = _Stage("leave", step, (current,))
                else:
                    stage = _Stage("error", step, (current, failure))
                result = yield stage
                failure = result.error
                if failure is None:
                    current, source = result.value, stage
            if _overrides(step, "cleanup"):
                result = yield _Stage("cleanup", step)
                failure = _first_failure(failure, result.error)

        if self.check_types and failure is None:
            spec = chain.output_spec
            if not _matches(current, spec):
                by = f"{source.step_name}.{source.name}" if source else "its last step"
                failure = ExecutionError(
                    f"Chain {chain.name!r} must return {_type_name(spec)} but {by} "
                    f"returned {_type_name(type(current))}"
                )
        return _Outcome(current, failure)

    def _stream_flow(
        self,
        stream_chain: StreamChain[Any, Any, Any, Any],
        payload: Any,
        scope: _Scope,
    ) -> _Flow:
        # compile() has rejected stream chains without either.
        assert stream_chain.opener is not None
        assert stream_chain.processor is not None

        try:
            opener = self._new_step(stream_chain.opener, scope)
        except Exception as err:
            return _Outcome(None, err)

        stream = _Stage("stream", opener, (payload,))
        result = yield stream
        if result.error is None:
            result = yield _FanOut(stream_chain.processor, result.value)
        if result.error is None:
            result = yield _Stage("collect", opener, (payload, result.value))
        if stream.began and isinstance(result.error, Exception):
            result = yield _Stage("error", opener, (payload, result.error))
        if stream.began and _overrides(opener, "cleanup"):
            cleanup = yield _Stage("cleanup", opener)
            result = _Outcome(result.value, _first_failure(result.error, cleanup.error))
        return result

    # ----------------------------------------------------------------------
    # Placement: which thread runs a chain, and its stages
    # ----------------------------------------------------------------------

    def _new_scope(self, *, sync_only: bool) -> _Scope:
        return _Scope(execution_id=next(self._execution_ids), sync_only=sync_only)

    def _run_node_sync(self, node: _Node, payload: Any, parent: _Scope) -> Any:
        scope = parent.enter(node)
        policy = scope.policy
        if isinstance(policy, AsyncPolicy):
            raise ExecutionError(f"Chain {node.name!r} requires async execution")
        if policy is None or self._is_current_policy(policy):
            here = replace(scope, context=None)
            if scope.context is None:
                return self._drive_sync(node, payload, here)
            return scope.fork_context().run(self._drive_sync, node, payload, here)
        if _stays_on(node, policy):
            return self._send_node(node, payload, scope, policy).join()
        return self._drive_sync(
            node, payload, replace(scope, context=scope.fork_context())
        )

    async def _run_node_async(self, node: _Node, payload: Any, parent: _Scope) -> Any:
        scope = parent.enter(node)
        policy = scope.policy
        if (
            policy is None
            or (isinstance(policy, AsyncPolicy) and not policy.isolated)
            or self._is_current_policy(policy)
        ):
            here = replace(scope, context=None)
            if scope.context is None:
                return await self._drive_async(node, payload, here)
            # The parent's stages run elsewhere, in a context of their own. A
            # task is the way to run this chain in that context.
            task = asyncio.create_task(
                self._drive_async(node, payload, here), context=scope.fork_context()
            )
            try:
                return await _settle(task, task.cancel)
            finally:
                del task
        if not isinstance(policy, AsyncPolicy) and _stays_on(node, policy):
            return await self._send_node(node, payload, scope, policy).settle()
        return await self._drive_async(
            node, payload, replace(scope, context=scope.fork_context())
        )

    def _send_node(
        self,
        node: _Node,
        payload: Any,
        scope: _Scope,
        policy: ThreadPolicy | ThreadPoolPolicy,
    ) -> _Work:
        """
        Run a whole chain on one worker.

        WHY only when nothing in it leaves the policy: a worker that waits for
        another worker can deadlock, by waiting for itself further down or for
        a chain that takes the same two lanes in the other order. Every other
        chain is driven from outside, one stage at a time.
        """
        stop = threading.Event()
        there = replace(scope, context=None, stop=stop)
        return self._send(
            policy,
            scope.fork_context(),
            lambda: self._drive_sync(node, payload, there),
            stop,
        )

    def _send(
        self,
        policy: ThreadPolicy | ThreadPoolPolicy,
        context: contextvars.Context,
        call: Callable[[], Any],
        stop: threading.Event | None = None,
    ) -> _Work:
        executor = self._available_executor(policy, context)

        def hold_and_call() -> Any:
            with _holding(executor):
                return call()

        future = executor.submit(context.run, hold_and_call)

        def cancel() -> None:
            if stop is not None:
                stop.set()
            future.cancel()

        return _Work(future, cancel)

    def _send_coroutine(
        self,
        policy: ThreadPolicy | ThreadPoolPolicy,
        context: contextvars.Context,
        call: Callable[[], Coroutine[Any, Any, Any]],
    ) -> _Work:
        # WHY a loop per call: the worker's thread has none. Loop-bound objects
        # made in enter() are therefore unusable in later stages, which is what
        # PlacementWarning is about.
        executor = self._available_executor(policy, context)
        stop = threading.Event()
        running: list[tuple[asyncio.AbstractEventLoop, asyncio.Task[Any]]] = []

        # Not the task's own result: the Runner's frames refer to the task, and an
        # exception to them, which is the cycle described above _Work.
        ended: list[_Outcome] = []

        async def hold_and_call() -> None:
            task = asyncio.current_task()
            assert task is not None
            running.append((asyncio.get_running_loop(), task))
            try:
                if stop.is_set():
                    raise asyncio.CancelledError
                with _holding(executor):
                    ended.append(_Outcome(await call()))
            except BaseException as err:
                ended.append(_Outcome(None, err))

        def run() -> Any:
            with asyncio.Runner() as runner:
                runner.run(hold_and_call(), context=context)
            return ended.pop().unwrap()

        future = executor.submit(run)

        def cancel() -> None:
            stop.set()
            future.cancel()
            for loop, task in running:
                with suppress(RuntimeError):  # the loop has closed
                    loop.call_soon_threadsafe(task.cancel)

        return _Work(future, cancel)

    def _available_executor(
        self,
        policy: ThreadPolicy | ThreadPoolPolicy,
        context: contextvars.Context,
    ) -> ThreadPoolExecutor:
        executor = self._executor(policy)
        holds = context.get(_HOLDS, ())
        held = sum(hold.active and hold.executor is executor for hold in holds)
        if held >= executor._max_workers:
            label = self._policy_label(policy)
            raise ExecutionError(
                f"{label} has no free worker and never will: the stage it is running "
                "is waiting for this run. Nest the inner chain with .use(...) "
                "instead of calling the runtime inside a stage, or give the inner "
                "chain a different policy."
            )
        return executor

    def _is_current_policy(self, policy: Policy) -> bool:
        """Whether this very thread is one that ``policy`` names."""
        return getattr(self._thread_state, "key", None) == self._policy_key(policy)

    @staticmethod
    def _policy_key(policy: Policy) -> PolicyKey:
        return (type(policy), policy.name)

    # ----------------------------------------------------------------------
    # Drivers: perform what a flow asks for
    # ----------------------------------------------------------------------

    def _drive_sync(self, node: _Node, payload: Any, scope: _Scope) -> Any:
        flow = self._flow(node, payload, scope)
        try:
            request = next(flow)
            while True:
                try:
                    outcome = _Outcome(self._perform_sync(request, scope))
                except BaseException as err:
                    outcome = _Outcome(None, err)
                request = flow.send(outcome)
        except StopIteration as done:
            outcome = done.value
        try:
            return outcome.unwrap()
        finally:
            del outcome

    async def _drive_async(self, node: _Node, payload: Any, scope: _Scope) -> Any:
        flow = self._flow(node, payload, scope)
        try:
            request = next(flow)
            while True:
                try:
                    outcome = _Outcome(await self._perform_async(request, scope))
                except GeneratorExit:
                    # The loop was closed under this coroutine: nothing can be
                    # awaited any more.
                    raise
                except BaseException as err:
                    outcome = _Outcome(None, err)
                request = flow.send(outcome)
        except StopIteration as done:
            outcome = done.value
        try:
            return outcome.unwrap()
        finally:
            del outcome

    def _perform_sync(self, request: _Stage | _Nested | _FanOut, scope: _Scope) -> Any:
        if isinstance(request, _Nested):
            return self._run_node_sync(request.node, request.payload, scope)
        if isinstance(request, _FanOut):
            return self._map_sync(request.processor, request.items, scope)
        if scope.stop is not None and scope.stop.is_set() and request.name != "cleanup":
            raise asyncio.CancelledError
        if scope.context is None:
            return self._execute_sync(request, scope)
        return self._send_stage(request, scope, scope.context).join()

    async def _perform_async(
        self, request: _Stage | _Nested | _FanOut, scope: _Scope
    ) -> Any:
        if isinstance(request, _Nested):
            return await self._run_node_async(request.node, request.payload, scope)
        if isinstance(request, _FanOut):
            return await self._map_async(request.processor, request.items, scope)
        if scope.context is not None:
            return await self._send_stage(request, scope, scope.context).settle()
        if request.name != "cleanup":
            return await self._execute_async(request, scope)
        # In a task of its own, because this one may be cancelled again: anyio
        # does so on every pass of the loop until its scope exits.
        this_task = asyncio.current_task()
        assert this_task is not None
        return await _settle(
            asyncio.create_task(
                self._execute_async(request, scope), context=this_task.get_context()
            ),
            cancel=None,
        )

    def _send_stage(
        self, stage: _Stage, scope: _Scope, context: contextvars.Context
    ) -> _Work:
        """Run one stage on the thread or event loop its policy names."""
        policy = scope.policy
        assert policy is not None
        cancellable = stage.name != "cleanup"
        if isinstance(policy, AsyncPolicy):
            return self.get_async_portal(policy).submit(
                self._execute_async(stage, scope), context, cancellable=cancellable
            )
        if _is_async_callable(stage.method):
            work = self._send_coroutine(
                policy, context, lambda: self._execute_async(stage, scope)
            )
        else:
            work = self._send(policy, context, lambda: self._execute_sync(stage, scope))
        return work if cancellable else replace(work, cancel=None)

    # ----------------------------------------------------------------------
    # Fan-out
    # ----------------------------------------------------------------------

    def _map_sync(
        self, processor: Chain[Any, Any], items: list[Any], scope: _Scope
    ) -> list[Any]:
        policy = processor.policy or scope.policy
        on_worker = policy is not None and self._is_current_policy(policy)
        stays = policy is not None and _stays_on(processor, policy)
        if (
            not items
            or not isinstance(policy, ThreadPoolPolicy)
            or (on_worker and not stays)
        ):
            return [self._run_node_sync(processor, item, scope) for item in items]

        stop = threading.Event()
        there = replace(scope, context=None, stop=scope.stop or stop)
        results: list[Any] = [None] * len(items)
        pending = iter(enumerate(items))
        lock = threading.Lock()
        failures: list[BaseException] = []

        def drain() -> None:
            while not failures and not stop.is_set():
                with lock:
                    index, item = next(pending, (None, None))
                if index is None:
                    return
                try:
                    results[index] = self._run_node_sync(processor, item, there)
                except BaseException as err:
                    failures.append(err)

        size = min(policy.workers, len(items))
        if stays:
            executor = (
                self._executor(policy)
                if on_worker
                else self._available_executor(policy, scope.fork_context())
            )
        else:
            # Items that leave the pool are driven from threads outside it, so
            # that no pool worker waits for another worker (see _send_node).
            executor = ThreadPoolExecutor(size, "py-interceptors-fan-out")

        def hold_and_drain() -> None:
            with _holding(executor):
                drain()

        futures = [
            executor.submit(scope.fork_context().run, hold_and_drain)
            for _ in range(size - int(on_worker))
        ]
        try:
            if on_worker:
                drain()
                futures = [future for future in futures if not future.cancel()]
            for future in futures:
                future.result()
        except BaseException:
            stop.set()
            wait_for_futures(futures)
            raise
        finally:
            if not stays:
                executor.shutdown()
        try:
            if failures:
                raise failures[0]
            return results
        finally:
            failures.clear()

    async def _map_async(
        self, processor: Chain[Any, Any], items: list[Any], scope: _Scope
    ) -> list[Any]:
        parallelism = self._map_parallelism_async(processor, scope.policy)
        if parallelism == 1:
            return [
                await self._run_node_async(processor, item, scope) for item in items
            ]

        semaphore = asyncio.Semaphore(parallelism or len(items))
        in_task = replace(scope, context=None)

        async def run_one(item: Any) -> Any:
            async with semaphore:
                return await self._run_node_async(processor, item, in_task)

        only_failure: Exception | None = None
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [
                    group.create_task(run_one(item), context=scope.fork_context())
                    for item in items
                ]
        except ExceptionGroup as err:
            if len(err.exceptions) > 1:
                raise
            only_failure = err.exceptions[0]
        try:
            if only_failure is not None:
                # Outside the except block, so that the item's exception keeps
                # its own __cause__ and __context__.
                raise only_failure
            return [task.result() for task in tasks]
        finally:
            del only_failure, tasks

    def _map_parallelism_async(
        self,
        processor: Chain[Any, Any],
        inherited_policy: Policy | None,
    ) -> int | None:
        policy = processor.policy or inherited_policy
        if isinstance(policy, ThreadPolicy):
            return 1
        if isinstance(policy, ThreadPoolPolicy):
            return policy.workers
        if isinstance(policy, AsyncPolicy):
            return None
        return None if _async_reason(processor) else 1

    # ----------------------------------------------------------------------
    # One stage, on the thread it belongs to
    # ----------------------------------------------------------------------

    def _execute_sync(self, stage: _Stage, scope: _Scope) -> Any:
        stage.began = True
        with self._observe(stage, scope):
            self._check_input(stage)
            result = stage.call()
            if isawaitable(result) or (
                stage.name == "stream" and isinstance(result, AsyncIterable)
            ):
                if scope.sync_only:
                    if iscoroutine(result):
                        result.close()
                    raise ExecutionError(
                        f"{stage.step_name}.{stage.name} returned an awaitable under "
                        "run_sync; declare it async def and use run_blocking or "
                        "run_async"
                    )
                result = asyncio.run(_resolve(stage, result))
            elif stage.name == "stream":
                result = list(_require_iterable(result))
            self._check_output(stage, result)
            return result

    async def _execute_async(self, stage: _Stage, scope: _Scope) -> Any:
        stage.began = True
        with self._observe(stage, scope):
            self._check_input(stage)
            result = await _resolve(stage, stage.call())
            self._check_output(stage, result)
            return result

    def _check_input(self, stage: _Stage) -> None:
        if not self.check_types:
            return
        step = stage.step
        if stage.name in ("enter", "stream"):
            _require_type(stage, "received", stage.args[0], "input_type")
        elif stage.name == "collect" and isinstance(step, StreamInterceptor):
            for item in stage.args[1]:
                _require_type(stage, "received an item of type", item, "collect_type")

    def _check_output(self, stage: _Stage, result: Any) -> None:
        # leave and error of an Interceptor are checked by _chain_flow: they
        # return the chain's type, not the step's own output_type.
        if not self.check_types:
            return
        if stage.name == "stream":
            for item in result:
                _require_type(stage, "emitted", item, "emit_type")
        elif stage.name in ("enter", "collect") or (
            stage.name == "error" and isinstance(stage.step, StreamInterceptor)
        ):
            _require_type(stage, "returned", result, "output_type")

    @contextmanager
    def _observe(self, stage: _Stage, scope: _Scope) -> Iterator[None]:
        """Time one stage and report how it ended to the observers."""
        start = time.perf_counter()
        try:
            yield
        except BaseException as err:
            err.add_note(
                f"py_interceptors chain={scope.path[-1]!r} path={scope.path!r} "
                f"step={stage.step_name!r} stage={stage.name!r} "
                f"policy={self._policy_label(scope.policy)!r}"
            )
            try:
                self._emit_event(stage, scope, start, err)
            except Exception as observer_err:
                if isinstance(err, Exception):
                    raise
                # An observer must not turn a cancellation into something else.
                err.add_note(f"py_interceptors observer failed: {observer_err!r}")
            raise
        self._emit_event(stage, scope, start, None)

    def _emit_event(
        self,
        stage: _Stage,
        scope: _Scope,
        start: float,
        error: BaseException | None,
    ) -> None:
        if not self._observers:
            return

        event = ExecutionEvent(
            execution_id=scope.execution_id,
            chain=scope.path[-1],
            path=scope.path,
            stage=stage.name,
            step=stage.step_name,
            policy=self._policy_label(scope.policy),
            thread=threading.current_thread().name,
            elapsed_ms=(time.perf_counter() - start) * 1000,
            error=error,
        )
        for observer in tuple(self._observers):
            observer(event)

    @staticmethod
    def _policy_label(policy: Policy | None) -> str | None:
        if policy is None:
            return None
        if isinstance(policy, ThreadPolicy):
            return f"ThreadPolicy({policy.name!r})"
        if isinstance(policy, ThreadPoolPolicy):
            return f"ThreadPoolPolicy({policy.name!r}, workers={policy.workers})"
        if policy.name is None:
            return "AsyncPolicy()"
        if policy.isolated:
            return f"AsyncPolicy({policy.name!r}, isolated=True)"
        return f"AsyncPolicy({policy.name!r})"

    @staticmethod
    def _new_step(item: Any, scope: _Scope) -> Any:
        """Instantiate a step class and set its dependencies."""
        direct: Mapping[str, object] = {}
        if isinstance(item, BoundInterceptor):
            step_cls: Any = item.interceptor_type
            direct = dict(item.kwargs)
        else:
            step_cls = item

        try:
            step = step_cls()
        except Exception as err:
            raise ExecutionError(f"Could not instantiate {step_cls.__name__}") from err
        resolved = resolve_step_dependencies(step_cls, direct, scope.provides)
        for attr, value in resolved.items():
            setattr(step, attr, value)
        return step


def _first_failure(
    failure: BaseException | None, cleanup_error: BaseException | None
) -> BaseException | None:
    """
    What a run fails with after a cleanup: the first failure, so that a broken
    cleanup neither hides the cause nor swallows a cancellation.
    """
    if cleanup_error is None:
        return failure
    if failure is None or (
        isinstance(failure, Exception) and not isinstance(cleanup_error, Exception)
    ):
        return cleanup_error
    if isinstance(cleanup_error, Exception):  # not just a repeated cancellation
        failure.add_note(f"py_interceptors cleanup also failed: {cleanup_error!r}")
    return failure


async def _resolve(stage: _Stage, result: object) -> Any:
    if isawaitable(result):
        result = await cast(Awaitable[object], result)
    if stage.name != "stream":
        return result
    if isinstance(result, AsyncIterable):
        return [item async for item in result]
    return list(_require_iterable(result))


def _require_iterable(value: object) -> Iterable[Any]:
    if not isinstance(value, Iterable):
        raise ExecutionError("StreamInterceptor.stream must return an iterable")
    return value


def _require_type(stage: _Stage, verb: str, value: object, attr: str) -> None:
    spec = getattr(stage.step, attr)
    if not _matches(value, spec):
        raise ExecutionError(
            f"{stage.step_name}.{stage.name} {verb} {_type_name(type(value))} "
            f"but declares {attr} = {_type_name(spec)}"
        )
