"""Any nesting of policies runs, or fails at once and says what to do instead."""

import asyncio
import contextvars
import random
import threading
import warnings
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

import pytest
from doubles import (
    AsyncIdentity,
    Fan,
    Identity,
    Rendezvous,
    Work,
    apply_policy,
)

from py_interceptors import (
    AsyncPolicy,
    Chain,
    ExecutionError,
    ExecutionEvent,
    Interceptor,
    PlacementWarning,
    Policy,
    Runtime,
    StreamChain,
    StreamInterceptor,
    ThreadPolicy,
    ThreadPoolPolicy,
    chain,
    stream_chain,
)

A = ThreadPolicy("lane-a")
B = ThreadPolicy("lane-b")
ONE = ThreadPoolPolicy("one", workers=1)
POOL = ThreadPoolPolicy("pool", workers=2)


def run_with_sync(runtime: Runtime, workflow: Chain[Work, Work], ctx: Work) -> Work:
    return runtime.run_sync(workflow, ctx)


def run_with_async(runtime: Runtime, workflow: Chain[Work, Work], ctx: Work) -> Work:
    return asyncio.run(runtime.run_async(workflow, ctx))


def run_with_blocking(runtime: Runtime, workflow: Chain[Work, Work], ctx: Work) -> Work:
    return runtime.run_blocking(workflow, ctx)


type Run = Callable[[Runtime, Chain[Work, Work], Work], Work]
RUNS = pytest.mark.parametrize(
    "run", [run_with_sync, run_with_async, run_with_blocking]
)


def nest(*policies: Policy) -> Chain[Work, Work]:
    """One chain per policy, the first outermost, each with one step of its own."""
    innermost, *outer = reversed(policies)
    built: Chain[Work, Work] = chain(innermost.name or "").use(Identity).build()
    built = built.on(innermost)
    for policy in outer:
        built = chain(policy.name or "").use(Identity).use(built).on(policy).build()
    return built


@RUNS
@pytest.mark.parametrize(
    "policies",
    [(A, B, A), (ONE, A, ONE), (A, ONE, B, A, ONE)],
    ids=lambda ps: "-".join(p.name for p in ps),
)
def test_a_lane_can_be_reentered_from_further_down(
    run: Run, policies: tuple[Policy, ...]
) -> None:
    events: list[ExecutionEvent] = []

    with Runtime().add_observer(events.append) as runtime:
        assert run(runtime, nest(*policies), Work(7)) == Work(7)

    enters = [e.thread.rpartition("_")[0] for e in events if e.stage == "enter"]
    assert enters == [policy.name for policy in policies]


@RUNS
def test_two_chains_can_take_two_lanes_in_opposite_order(run: Run) -> None:
    # Each chain reaches its second lane only once both hold their first.
    both = threading.Barrier(2, timeout=5)

    def crossing(first: Policy, second: Policy) -> Chain[Work, Work]:
        inner = chain("second").use(Identity).on(second).build()
        return chain("first").use(Rendezvous, barrier=both).use(inner).on(first).build()

    with Runtime() as runtime:
        callers = [
            threading.Thread(target=run, args=(runtime, workflow, Work()), daemon=True)
            for workflow in (crossing(A, B), crossing(B, A))
        ]
        for caller in callers:
            caller.start()
        for caller in callers:
            caller.join(10)
        assert not any(caller.is_alive() for caller in callers)


@RUNS
def test_pooled_items_can_leave_the_pool_and_come_back(run: Run) -> None:
    events: list[ExecutionEvent] = []
    stage = stream_chain("fan").stream(Fan).map(nest(POOL, A, POOL)).on(POOL).build()

    with Runtime().add_observer(events.append) as runtime:
        assert run(runtime, chain("w").use(stage).build(), Work(6)) == Work(15)

    prefixes = {e.thread.rpartition("_")[0] for e in events if "fan" in e.path}
    assert prefixes == {"pool", "lane-a"}


def test_items_that_leave_the_pool_still_run_in_parallel() -> None:
    per_item = (
        chain("item")
        .use(Rendezvous, barrier=threading.Barrier(2, timeout=5))
        .use(chain("away").use(Identity).on(A))
        .on(POOL)
        .build()
    )
    stage = stream_chain("fan").stream(Fan).map(per_item).build()

    with Runtime() as runtime:
        assert runtime.run_sync(chain("w").use(stage).build(), Work(4)) == Work(6)


@RUNS
def test_two_fan_outs_can_each_need_the_others_pool(run: Run) -> None:
    left = ThreadPoolPolicy("left", workers=2)
    right = ThreadPoolPolicy("right", workers=2)
    # Holds every worker of both pools before any item moves to the other one.
    all_busy = threading.Barrier(4, timeout=5)

    def crossing(first: Policy, second: Policy) -> Chain[Work, Work]:
        per_item = (
            chain("item")
            .use(Rendezvous, barrier=all_busy)
            .use(chain("away").use(Identity).on(second))
            .on(first)
            .build()
        )
        return chain("w").use(stream_chain("fan").stream(Fan).map(per_item)).build()

    with Runtime() as runtime:
        callers = [
            threading.Thread(target=run, args=(runtime, workflow, Work(2)), daemon=True)
            for workflow in (crossing(left, right), crossing(right, left))
        ]
        for caller in callers:
            caller.start()
        for caller in callers:
            caller.join(10)
        assert not any(caller.is_alive() for caller in callers)


# --------------------------------------------------------------------------
# Calling the runtime inside a stage
# --------------------------------------------------------------------------


class Call(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    call: Callable[[Work], Work]

    def enter(self, ctx: Work) -> Work:
        return self.call(ctx)


class CallAsync(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    call: Callable[[Work], Work]

    async def enter(self, ctx: Work) -> Work:
        return await asyncio.to_thread(self.call, ctx)


class Greeting:
    def __init__(self, text: str) -> None:
        self.text = text


class Greet(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    heard: list[str]
    greeting: Greeting = Greeting("default")

    def enter(self, ctx: Work) -> Work:
        self.heard.append(self.greeting.text)
        return ctx


def test_a_nested_run_is_a_run_of_its_own() -> None:
    heard: list[str] = []
    events: list[ExecutionEvent] = []
    inner = chain("inner").use(Greet, heard=heard).build()

    with Runtime().add_observer(events.append) as runtime:
        outer = (
            chain("outer")
            .provide(greeting=Greeting("from outside"))
            .use(Call, call=lambda ctx: runtime.run_sync(inner, ctx))
            .build()
        )
        runtime.run_sync(outer, Work())

    assert heard == ["default"]
    assert {(e.execution_id, e.path) for e in events} == {
        (1, ("outer",)),
        (2, ("inner",)),
    }


@pytest.mark.parametrize("step", [Call, CallAsync])
def test_waiting_for_the_lane_a_stage_occupies_fails_and_says_why(
    step: type[Interceptor[Work, Work]],
) -> None:
    """Neither call can use the worker it came from: one needs a loop, one left it."""
    lane = chain("inner").use(AsyncIdentity if step is Call else Identity).on(A).build()

    with Runtime() as runtime:
        workflow = (
            chain("outer")
            .use(step, call=lambda ctx: runtime.run_blocking(lane, ctx))
            .on(A)
            .build()
        )
        with pytest.raises(ExecutionError, match=r"no free worker.*Nest the inner"):
            asyncio.run(runtime.run_async(workflow, Work()))
        # The lane itself is unharmed.
        assert runtime.run_blocking(lane, Work(3)) == Work(3)


FROM_SYNC = pytest.mark.parametrize("run", [run_with_sync, run_with_blocking])


@FROM_SYNC
def test_a_sync_run_from_a_stage_reuses_the_lane_it_is_on(run: Run) -> None:
    events: list[ExecutionEvent] = []

    with Runtime().add_observer(events.append) as runtime:
        workflow = (
            chain("outer")
            .use(Call, call=lambda ctx: run(runtime, nest(A, B, A), ctx))
            .on(A)
            .build()
        )
        runtime.run_sync(workflow, Work())

    inner = [e.thread for e in events if e.stage == "enter" and e.path[0] == "lane-a"]
    assert inner == ["lane-a_0", "lane-b_0", "lane-a_0"]


@FROM_SYNC
def test_every_worker_of_a_pool_can_start_a_run_on_that_pool(run: Run) -> None:
    all_busy = threading.Barrier(POOL.workers, timeout=5)
    events: list[ExecutionEvent] = []
    inner = chain("inner").use(Identity).on(POOL).build()

    with Runtime().add_observer(events.append) as runtime:

        def start_inner(ctx: Work) -> Work:
            all_busy.wait()
            return run(runtime, inner, ctx)

        outer = chain("outer").use(Call, call=start_inner).on(POOL).build()
        callers = [
            threading.Thread(target=run, args=(runtime, outer, Work()), daemon=True)
            for _ in range(POOL.workers)
        ]
        for caller in callers:
            caller.start()
        for caller in callers:
            caller.join(10)
        assert not any(caller.is_alive() for caller in callers)

    def workers(name: str) -> list[str]:
        return sorted(
            e.thread for e in events if e.stage == "enter" and e.chain == name
        )

    assert workers("inner") == workers("outer") == ["pool_0", "pool_1"]


def test_run_blocking_on_its_own_pool_behaves_as_it_does_elsewhere() -> None:
    seen: contextvars.ContextVar[str] = contextvars.ContextVar("seen", default="-")

    class SetsAndAwaits(Interceptor[Work, Work]):
        input_type = Work
        output_type = Work

        def enter(self, ctx: Work) -> Awaitable[Work]:
            seen.set("inner")
            return asyncio.sleep(0, ctx)

    inner = chain("inner").use(SetsAndAwaits).on(POOL).build()
    resized = inner.on(ThreadPoolPolicy("pool", workers=3))
    after: list[str] = []

    with Runtime() as runtime:

        def call(ctx: Work) -> Work:
            result = runtime.run_blocking(inner, ctx)
            after.append(seen.get())
            with pytest.raises(ExecutionError, match="already exists with workers=2"):
                runtime.run_blocking(resized, ctx)
            return result

        workflow = chain("outer").use(Call, call=call).on(POOL).build()
        assert runtime.run_blocking(workflow, Work(4)) == Work(4)

    assert after == ["-"]


# --------------------------------------------------------------------------
# Placements worth a warning
# --------------------------------------------------------------------------


class KeepsAClient(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    async def enter(self, ctx: Work) -> Work:
        self._loop = asyncio.get_running_loop()
        return ctx

    async def cleanup(self) -> None:
        assert self._loop is asyncio.get_running_loop()


@pytest.mark.parametrize("policy", [A, POOL], ids=["lane", "pool"])
def test_compile_warns_when_async_stages_would_not_share_a_loop(policy: Policy) -> None:
    workflow = chain("orders").use(chain("fetch").use(KeepsAClient)).on(policy).build()

    with pytest.warns(PlacementWarning) as caught:
        Runtime().compile(workflow, initial=Work)

    message = str(caught[0].message)
    assert "KeepsAClient in orders > fetch has async enter and cleanup" in message
    assert ".on(AsyncPolicy())" in message
    assert caught[0].filename == __file__


@pytest.mark.parametrize(
    "policy", [None, AsyncPolicy(), AsyncPolicy("io", isolated=True)]
)
def test_the_suggested_placements_do_not_warn_and_do_share_a_loop(
    policy: Policy | None,
) -> None:
    child = apply_policy(chain("fetch").use(KeepsAClient).build(), policy)
    parent = chain("orders").use(Identity).use(child).build()
    workflow = parent if policy is None else parent.on(A)

    with warnings.catch_warnings(), Runtime() as runtime:
        warnings.simplefilter("error")
        asyncio.run(runtime.run_async(workflow, Work()))


def test_a_placement_warning_can_be_overridden_or_made_an_error() -> None:
    workflow = chain("orders").use(KeepsAClient).on(A).build()

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", PlacementWarning)
        Runtime().compile(workflow, initial=Work)
        warnings.simplefilter("error", PlacementWarning)
        with pytest.raises(PlacementWarning):
            Runtime().compile(workflow, initial=Work)


def test_run_sync_names_the_async_step_and_the_way_out() -> None:
    workflow = chain("w").use(chain("inner").use(AsyncIdentity)).build()

    with pytest.raises(ExecutionError) as exc_info:
        Runtime().run_sync(workflow, Work())

    assert "AsyncIdentity.enter is async" in str(exc_info.value)
    assert "run_blocking" in str(exc_info.value)


# --------------------------------------------------------------------------
# Random trees: placement changes where stages run, never what they do
# --------------------------------------------------------------------------

THREADED: list[Policy | None] = [None, A, B, ONE, POOL]
ANY: list[Policy | None] = [
    *THREADED,
    AsyncPolicy(),
    AsyncPolicy("io", isolated=True),
]


class Boom(Exception):
    pass


@dataclass(frozen=True)
class Item:
    """``at`` tells apart the items a fan-out sends through one step."""

    at: tuple[int, ...] = ()


class Probe(Interceptor[Item, Item]):
    input_type = Item
    output_type = Item

    key: int
    fails: bool
    recovers: bool
    trace: dict[tuple[int, tuple[int, ...]], list[str]]

    def enter(self, ctx: Item) -> Item:
        self._stages = self.trace[self.key, ctx.at]
        self._stages.append("enter")
        if self.fails:
            raise Boom
        return ctx

    def leave(self, ctx: Item) -> Item:
        self._stages.append("leave")
        return ctx

    def error(self, ctx: Item, err: Exception) -> Item:
        self._stages.append("error")
        if self.recovers:
            return ctx
        raise err

    def cleanup(self) -> None:
        self._stages.append("cleanup")


class AsyncProbe(Probe):
    async def enter(self, ctx: Item) -> Item:  # type: ignore[override]
        await asyncio.sleep(0)
        return super().enter(ctx)

    async def cleanup(self) -> None:  # type: ignore[override]
        await asyncio.sleep(0)
        super().cleanup()


class SplitItem(StreamInterceptor[Item, Item, Item, Item]):
    input_type = emit_type = collect_type = output_type = Item

    def stream(self, ctx: Item) -> list[Item]:
        return [Item((*ctx.at, index)) for index in range(3)]

    def collect(self, ctx: Item, items: Iterable[Item]) -> Item:
        return ctx


class Tree:
    """A random workflow, buildable with and without its policies."""

    def __init__(self, seed: int, policies: list[Policy | None]) -> None:
        self.rng = random.Random(seed)
        self.policies = policies
        self.keys = 0
        self.shape = self.make_chain(depth=0, in_fan_out=False)

    def make_chain(self, depth: int, in_fan_out: bool) -> tuple[object, ...]:
        rng = self.rng
        items: list[object] = []
        for _ in range(rng.randint(1, 3)):
            kind = rng.random()
            if depth < 4 and kind < 0.4:
                items.append(self.make_chain(depth + 1, in_fan_out))
            elif depth < 3 and kind < 0.55 and not in_fan_out:
                policy = rng.choice(self.policies)
                items.append(("fan", policy, self.make_chain(depth + 1, True)))
            else:
                self.keys += 1
                # Which siblings a failing item stops is a matter of timing, so
                # failures stay outside fan-outs, where the outcome is fixed.
                fails = not in_fan_out and rng.random() < 0.12
                is_async = len(self.policies) > len(THREADED) and rng.random() < 0.3
                items.append(
                    ("step", self.keys, fails, rng.random() < 0.3, is_async),
                )
        return ("chain", rng.choice(self.policies), items)

    def build(
        self, trace: dict[tuple[int, tuple[int, ...]], list[str]], placed: bool
    ) -> Chain[Item, Item]:
        def make(shape: object) -> Chain[Item, Item]:
            assert isinstance(shape, tuple)
            _, policy, items = shape
            built: Chain[Item, Item] = Chain("node")
            for item in items:
                if item[0] == "chain":
                    built = built.use(make(item))
                elif item[0] == "fan":
                    fan: StreamChain[Item, Item, Item, Item] = StreamChain("fan")
                    fan = fan.stream(SplitItem).map(make(item[2]))
                    built = built.use(fan.on(item[1]) if placed and item[1] else fan)
                else:
                    _, key, fails, recovers, is_async = item
                    built = built.use(
                        AsyncProbe if is_async else Probe,
                        key=key,
                        fails=fails,
                        recovers=recovers,
                        trace=trace,
                    )
            return apply_policy(built, policy if placed else None)

        return make(self.shape)


def outcome_of(run: Callable[[], object]) -> str:
    try:
        run()
    except Boom:
        return "failed"
    return "returned"


@pytest.mark.parametrize("seed", range(60))
def test_policies_do_not_change_what_a_sync_tree_does(seed: int) -> None:
    tree = Tree(seed, THREADED)
    plain: dict[tuple[int, tuple[int, ...]], list[str]] = defaultdict(list)
    expected = outcome_of(
        lambda: Runtime().run_sync(tree.build(plain, placed=False), Item())
    )

    with Runtime(check_types=True) as runtime:
        for run in (
            runtime.run_sync,
            runtime.run_blocking,
            lambda w, ctx: asyncio.run(runtime.run_async(w, ctx)),
        ):
            trace: dict[tuple[int, tuple[int, ...]], list[str]] = defaultdict(list)
            workflow = tree.build(trace, placed=True)
            assert outcome_of(lambda run=run, w=workflow: run(w, Item())) == expected  # type: ignore[misc]
            assert trace == plain


@pytest.mark.parametrize("seed", range(60))
def test_policies_do_not_change_what_an_async_tree_does(seed: int) -> None:
    tree = Tree(seed, ANY)
    plain: dict[tuple[int, tuple[int, ...]], list[str]] = defaultdict(list)
    trace: dict[tuple[int, tuple[int, ...]], list[str]] = defaultdict(list)

    with Runtime() as runtime:
        expected = outcome_of(
            lambda: runtime.run_blocking(tree.build(plain, placed=False), Item())
        )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", PlacementWarning)
            placed = tree.build(trace, placed=True)
            assert outcome_of(lambda: runtime.run_blocking(placed, Item())) == expected

    assert trace == plain


@pytest.mark.parametrize("seed", range(60))
@pytest.mark.filterwarnings("ignore::py_interceptors.PlacementWarning")
def test_cancelling_a_tree_anywhere_leaves_nothing_uncleaned(seed: int) -> None:
    tree = Tree(seed, ANY)
    trace: dict[tuple[int, tuple[int, ...]], list[str]] = defaultdict(list)
    workflow = tree.build(trace, placed=True)
    steps = random.Random(seed).randint(0, 25)

    async def cancel_after_some_steps() -> None:
        task = asyncio.create_task(runtime.run_async(workflow, Item()))
        for _ in range(steps):
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.wait([task])

    with Runtime() as runtime:
        asyncio.run(cancel_after_some_steps())
        for stages in trace.values():
            assert stages[0] == "enter"
            assert stages.count("cleanup") == 1
            assert stages[-1] == "cleanup"
