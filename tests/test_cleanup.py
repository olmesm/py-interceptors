"""``cleanup`` runs once for every step whose ``enter`` or ``stream`` was called."""

import asyncio
import contextvars
import threading
import time
from collections.abc import Iterable

import pytest
from doubles import AsyncIdentity, Fan, Identity, RaiseEnter, Work, apply_policy

from py_interceptors import (
    AsyncPolicy,
    Chain,
    ExecutionError,
    ExecutionEvent,
    Interceptor,
    Policy,
    Runtime,
    ThreadPolicy,
    ThreadPoolPolicy,
    chain,
    stream_chain,
)

LANE = ThreadPolicy("lane")
POOL = ThreadPoolPolicy("pool", workers=2)
PORTAL = AsyncPolicy("io", isolated=True)
POLICIES = [
    pytest.param(None, id="none"),
    pytest.param(LANE, id="lane"),
    pytest.param(POOL, id="pool"),
    pytest.param(AsyncPolicy(), id="caller-loop"),
    pytest.param(PORTAL, id="portal"),
]


class Traced(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    log: list[str]
    label: str = "step"

    def enter(self, ctx: Work) -> Work:
        self.log.append(f"{self.label} enter")
        return ctx

    def leave(self, ctx: Work) -> Work:
        self.log.append(f"{self.label} leave")
        return ctx

    def error(self, ctx: Work, err: Exception) -> Work:
        self.log.append(f"{self.label} error {type(err).__name__}")
        raise err

    def cleanup(self) -> None:
        self.log.append(f"{self.label} cleanup")


class AsyncTraced(Traced):
    async def cleanup(self) -> None:  # type: ignore[override]
        await asyncio.sleep(0.01)
        self.log.append(f"{self.label} cleanup")


class RaiseCleanup(Traced):
    def cleanup(self) -> None:
        super().cleanup()
        raise OSError("cleanup broke")


class RaiseInOwnEnter(Traced):
    def enter(self, ctx: Work) -> Work:
        super().enter(ctx)
        raise ValueError("boom")


class Recover(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    seen: list[Exception]

    def error(self, ctx: Work, err: Exception) -> Work:
        self.seen.append(err)
        return Work(-1)


class Hang(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    started: threading.Event

    async def enter(self, ctx: Work) -> Work:
        self.started.set()
        await asyncio.sleep(30)
        return ctx


class Block(Interceptor[Work, Work]):
    """A stage that cannot be interrupted: it runs until ``release`` is set."""

    input_type = Work
    output_type = Work

    log: list[str]
    started: threading.Event
    release: threading.Event

    def enter(self, ctx: Work) -> Work:
        self.started.set()
        self.release.wait(5)
        self.log.append("block done")
        return ctx


async def cancel_once_started(
    runtime: Runtime, workflow: Chain[Work, Work], started: threading.Event
) -> None:
    run = asyncio.create_task(runtime.run_async(workflow, Work()))
    await asyncio.to_thread(started.wait, 5)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert run.cancelled()


@pytest.mark.parametrize("policy", POLICIES)
def test_cleanup_follows_leave_and_nests(policy: Policy | None) -> None:
    log: list[str] = []
    workflow = apply_policy(
        chain("w")
        .provide(log=log)
        .use(Traced, label="outer")
        .use(Traced, label="inner")
        .build(),
        policy,
    )

    with Runtime() as runtime:
        asyncio.run(runtime.run_async(workflow, Work()))

    assert log == [
        "outer enter",
        "inner enter",
        "inner leave",
        "inner cleanup",
        "outer leave",
        "outer cleanup",
    ]


def test_cleanup_runs_for_the_step_whose_enter_raised() -> None:
    log: list[str] = []
    workflow = (
        chain("w")
        .provide(log=log)
        .use(Traced, label="outer")
        .use(RaiseInOwnEnter, label="broken")
        .build()
    )

    with pytest.raises(ValueError, match="boom"):
        Runtime().run_sync(workflow, Work())

    assert log == [
        "outer enter",
        "broken enter",
        "broken cleanup",
        "outer error ValueError",
        "outer cleanup",
    ]


def test_a_step_that_cannot_be_constructed_still_unwinds_the_others() -> None:
    class NeedsArgument(Interceptor[Work, Work]):
        input_type = Work
        output_type = Work

        def __init__(self, value: int) -> None: ...

    log: list[str] = []
    workflow = chain("w").use(Traced, log=log).use(NeedsArgument).build()

    with pytest.raises(ExecutionError, match="Could not instantiate NeedsArgument"):
        Runtime().run_sync(workflow, Work())

    assert log == ["step enter", "step error ExecutionError", "step cleanup"]


def test_cleanup_failure_fails_a_run_that_was_succeeding() -> None:
    log: list[str] = []
    seen: list[Exception] = []
    workflow = (
        chain("w")
        .provide(log=log)
        .use(Recover, seen=seen)
        .use(Traced, label="outer")
        .use(RaiseCleanup, label="inner")
        .build()
    )

    assert Runtime().run_sync(workflow, Work()) == Work(-1)
    assert log[-3:] == ["inner cleanup", "outer error OSError", "outer cleanup"]
    assert [str(err) for err in seen] == ["cleanup broke"]


def test_cleanup_failure_does_not_hide_the_first_failure() -> None:
    log: list[str] = []
    workflow = chain("w").use(RaiseCleanup, log=log).use(RaiseEnter).build()

    with pytest.raises(ValueError, match="boom") as exc_info:
        Runtime().run_sync(workflow, Work())

    assert any("cleanup broke" in note for note in exc_info.value.__notes__)


def test_only_overridden_cleanup_is_reported_to_observers() -> None:
    events: list[ExecutionEvent] = []
    workflow = chain("w").use(Traced, log=[]).use(Identity).build()

    Runtime().add_observer(events.append).run_sync(workflow, Work())

    assert [(e.step, e.stage) for e in events] == [
        ("Traced", "enter"),
        ("Identity", "enter"),
        ("Identity", "leave"),
        ("Traced", "leave"),
        ("Traced", "cleanup"),
    ]


def test_an_async_cleanup_makes_the_chain_async() -> None:
    workflow = chain("w").use(AsyncTraced, log=[]).build()

    with pytest.raises(ExecutionError, match=r"AsyncTraced\.cleanup is async"):
        Runtime().run_sync(workflow, Work())


# --------------------------------------------------------------------------
# Cancellation
# --------------------------------------------------------------------------


@pytest.mark.parametrize("step", [Traced, AsyncTraced])
@pytest.mark.parametrize("policy", POLICIES)
def test_cancellation_runs_cleanup_but_not_leave_or_error(
    policy: Policy | None, step: type[Traced]
) -> None:
    log: list[str] = []
    started = threading.Event()
    events: list[ExecutionEvent] = []
    workflow = apply_policy(
        chain("w")
        .provide(log=log)
        .use(step, label="outer")
        .use(step, label="inner")
        .use(Hang, started=started)
        .build(),
        policy,
    )

    with Runtime().add_observer(events.append) as runtime:
        begin = time.perf_counter()
        asyncio.run(cancel_once_started(runtime, workflow, started))

    assert time.perf_counter() - begin < 5
    assert log == ["outer enter", "inner enter", "inner cleanup", "outer cleanup"]
    assert [(e.step, e.stage) for e in events if e.error is not None] == [
        ("Hang", "enter")
    ]
    assert isinstance(events[2].error, asyncio.CancelledError)


@pytest.mark.parametrize("policy", [LANE, POOL], ids=["lane", "pool"])
def test_cancellation_waits_for_a_blocking_stage_before_cleaning_up(
    policy: Policy,
) -> None:
    log: list[str] = []
    started, release = threading.Event(), threading.Event()
    workflow = (
        chain("w")
        .provide(log=log)
        .use(Traced)
        .use(Block, started=started, release=release)
        .use(Traced, label="never")
        .on(policy)
        .build()
    )

    async def run() -> None:
        task = asyncio.create_task(runtime.run_async(workflow, Work()))
        await asyncio.to_thread(started.wait, 5)
        task.cancel()
        await asyncio.sleep(0.05)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    with Runtime() as runtime:
        asyncio.run(run())

    assert log == ["step enter", "block done", "step cleanup"]


@pytest.mark.parametrize("policy", POLICIES)
def test_repeated_cancellation_does_not_interrupt_cleanup(
    policy: Policy | None,
) -> None:
    """anyio cancels a task again on every pass of the loop until it exits."""
    log: list[str] = []
    started = threading.Event()
    workflow = apply_policy(
        chain("w").use(AsyncTraced, log=log).use(Hang, started=started).build(), policy
    )

    async def run() -> None:
        task = asyncio.create_task(runtime.run_async(workflow, Work()))
        await asyncio.to_thread(started.wait, 5)
        while not task.done():
            task.cancel()
            await asyncio.sleep(0)
        with pytest.raises(asyncio.CancelledError) as exc_info:
            await task
        notes = getattr(exc_info.value, "__notes__", [])
        assert not any("cleanup" in note for note in notes)

    with Runtime() as runtime:
        asyncio.run(run())

    assert log == ["step enter", "step cleanup"]


def test_a_broken_cleanup_or_observer_does_not_swallow_a_cancellation() -> None:
    log: list[str] = []
    started = threading.Event()

    def fail_on_cancel(event: ExecutionEvent) -> None:
        if isinstance(event.error, asyncio.CancelledError):
            raise RuntimeError("observer broke")

    workflow = (
        chain("w")
        .provide(log=log)
        .use(Traced, label="outer")
        .use(RaiseCleanup, label="inner")
        .use(Hang, started=started)
        .build()
    )

    with Runtime().add_observer(fail_on_cancel) as runtime:
        asyncio.run(cancel_once_started(runtime, workflow, started))

    assert log[-2:] == ["inner cleanup", "outer cleanup"]


def test_a_timeout_reports_as_a_timeout() -> None:
    log: list[str] = []
    workflow = chain("w").use(AsyncTraced, log=log).use(Hang, started=threading.Event())

    async def run() -> None:
        async with asyncio.timeout(0.02):
            await runtime.run_async(workflow, Work())

    with Runtime() as runtime, pytest.raises(TimeoutError):
        asyncio.run(run())

    assert log == ["step enter", "step cleanup"]


@pytest.mark.parametrize("parent_policy", [None, LANE], ids=["none", "lane"])
def test_cancellation_reaches_a_nested_chain_on_the_callers_loop(
    parent_policy: Policy | None,
) -> None:
    log: list[str] = []
    started = threading.Event()
    inner = (
        chain("inner")
        .use(Traced, label="inner")
        .use(Hang, started=started)
        .on(AsyncPolicy())
        .build()
    )
    workflow = apply_policy(
        chain("outer").provide(log=log).use(Traced, label="outer").use(inner).build(),
        parent_policy,
    )

    with Runtime() as runtime:
        asyncio.run(cancel_once_started(runtime, workflow, started))

    assert log == ["outer enter", "inner enter", "inner cleanup", "outer cleanup"]


def test_shutdown_lets_a_run_blocking_call_clean_up() -> None:
    log: list[str] = []
    started = threading.Event()
    lane_step = chain("lane").use(AsyncTraced, label="lane").on(LANE).build()
    workflow = (
        chain("w")
        .provide(log=log)
        .use(chain("io").use(AsyncTraced, label="io").use(Hang, started=started))
        .on(PORTAL)
        .build()
    )
    runtime = Runtime()
    # Create the isolated loop first: shutdown order must not depend on it.
    asyncio.run(runtime.run_async(chain("warm").use(AsyncIdentity).on(PORTAL), Work()))
    runtime.run_blocking(chain("warm").provide(log=[]).use(lane_step).build(), Work())
    outcome: list[BaseException] = []

    def call() -> None:
        try:
            runtime.run_blocking(workflow, Work())
        except BaseException as err:
            outcome.append(err)

    caller = threading.Thread(target=call)
    caller.start()
    started.wait(5)
    runtime.shutdown()
    caller.join(5)

    assert not caller.is_alive()
    assert log == ["io enter", "io cleanup"]
    assert [type(err).__name__ for err in outcome] == ["CancelledError"]


# --------------------------------------------------------------------------
# Stream stages
# --------------------------------------------------------------------------


class TracedFan(Fan):
    log: list[str]

    def stream(self, ctx: Work) -> Iterable[Work]:
        self.log.append("stream")
        return super().stream(ctx)

    def collect(self, ctx: Work, items: Iterable[Work]) -> Work:
        self.log.append("collect")
        return super().collect(ctx, items)

    def cleanup(self) -> None:
        self.log.append("fan cleanup")


class StreamFailsHalfway(TracedFan):
    def stream(self, ctx: Work) -> Iterable[Work]:
        self.log.append("stream")
        yield Work(1)
        raise ValueError("boom")


def test_stream_cleanup_runs_after_collect() -> None:
    log: list[str] = []
    stage = stream_chain("fan").stream(TracedFan).map(Identity).build()

    Runtime().run_sync(chain("w").provide(log=log).use(stage).build(), Work(2))

    assert log == ["stream", "collect", "fan cleanup"]


def test_stream_cleanup_runs_when_stream_itself_fails() -> None:
    log: list[str] = []
    stage = stream_chain("fan").stream(StreamFailsHalfway).map(Identity).build()

    with pytest.raises(ValueError, match="boom"):
        Runtime().run_sync(chain("w").provide(log=log).use(stage).build(), Work(2))

    assert log == ["stream", "fan cleanup"]


class FailFirst(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    async def enter(self, ctx: Work) -> Work:
        await asyncio.sleep(0.01 if ctx.value == 0 else 30)
        raise ValueError("boom")


@pytest.mark.parametrize("policy", [None, POOL, PORTAL], ids=["none", "pool", "portal"])
def test_siblings_of_a_failed_item_clean_up(policy: Policy | None) -> None:
    log: list[str] = []
    per_item = apply_policy(chain("item").use(Traced).use(FailFirst).build(), policy)
    stage = stream_chain("fan").stream(TracedFan).map(per_item).build()
    workflow = chain("w").provide(log=log).use(stage).build()

    with Runtime() as runtime, pytest.raises(ValueError, match="boom"):
        asyncio.run(runtime.run_async(workflow, Work(3)))

    assert log.count("step enter") == log.count("step cleanup")
    assert log.count("step enter") >= 2
    assert log[-1] == "fan cleanup"


# --------------------------------------------------------------------------
# Context variables
# --------------------------------------------------------------------------

SPAN: contextvars.ContextVar[str] = contextvars.ContextVar("span", default="no span")


class Span(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    def enter(self, ctx: Work) -> Work:
        self._token = SPAN.set("in span")
        return ctx

    def cleanup(self) -> None:
        SPAN.reset(self._token)  # raises when not in the context enter ran in


class AsyncSpan(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    async def enter(self, ctx: Work) -> Work:
        self._token = SPAN.set("in span")
        return ctx

    async def leave(self, ctx: Work) -> Work:
        SPAN.reset(self._token)
        return ctx


class ReadSpan(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    seen: list[str]

    async def enter(self, ctx: Work) -> Work:
        self.seen.append(SPAN.get())
        return ctx


@pytest.mark.filterwarnings("ignore::py_interceptors.PlacementWarning")
@pytest.mark.parametrize("span", [Span, AsyncSpan])
@pytest.mark.parametrize("inner_policy", POLICIES)
@pytest.mark.parametrize("outer_policy", POLICIES)
def test_a_context_variable_reaches_every_step_inside(
    outer_policy: Policy | None,
    inner_policy: Policy | None,
    span: type[Interceptor[Work, Work]],
) -> None:
    seen: list[str] = []
    inner = apply_policy(chain("inner").use(ReadSpan).build(), inner_policy)
    stage = stream_chain("fan").stream(Fan).map(inner).build()
    workflow = apply_policy(
        chain("outer")
        .provide(seen=seen)
        .use(span)
        .use(ReadSpan)
        .use(inner)
        .use(stage)
        .build(),
        outer_policy,
    )

    with Runtime() as runtime:
        asyncio.run(runtime.run_async(workflow, Work(2)))

    assert seen == ["in span"] * 4
