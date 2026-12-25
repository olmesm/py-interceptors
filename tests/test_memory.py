"""Payloads are freed as soon as nothing can use them, without the garbage collector."""

import asyncio
import gc
import threading
import time
import weakref
from collections.abc import Callable, Iterable, Iterator
from contextlib import suppress

import pytest

from py_interceptors import (
    AsyncPolicy,
    Chain,
    Interceptor,
    Policy,
    Runtime,
    StreamInterceptor,
    ThreadPolicy,
    ThreadPoolPolicy,
    chain,
    stream_chain,
)

LANE = ThreadPolicy("lane")
POOL = ThreadPoolPolicy("pool", workers=2)


class Table:
    """Stands for something large."""

    latest: weakref.ref["Table"]

    def __init__(self) -> None:
        Table.latest = weakref.ref(self)


def is_freed() -> bool:
    """Wait a little: a worker lets go just after it has handed over its result."""
    deadline = time.monotonic() + 2
    while Table.latest() is not None and time.monotonic() < deadline:
        time.sleep(0.001)
    return Table.latest() is None


class Load(Interceptor[int, Table]):
    input_type = int
    output_type = Table

    def enter(self, ctx: int) -> Table:
        return Table()


class Summarise(Interceptor[Table, int]):
    input_type = Table
    output_type = int

    def enter(self, ctx: Table) -> int:
        return 1


class IsFreed(Interceptor[int, bool]):
    input_type = int
    output_type = bool

    def enter(self, ctx: int) -> bool:
        return is_freed()


class Fail(Interceptor[Table, Table]):
    input_type = Table
    output_type = Table

    def enter(self, ctx: Table) -> Table:
        raise ValueError("boom")


class AsyncFail(Interceptor[Table, Table]):
    input_type = Table
    output_type = Table

    async def enter(self, ctx: Table) -> Table:
        await asyncio.sleep(0)
        raise ValueError("boom")


class Pass(Interceptor[Table, Table]):
    input_type = Table
    output_type = Table


class Rows(StreamInterceptor[Table, Table, Table, Table]):
    input_type = Table
    emit_type = Table
    collect_type = Table
    output_type = Table

    def stream(self, ctx: Table) -> Iterable[Table]:
        return [ctx, ctx, ctx]

    def collect(self, ctx: Table, items: Iterable[Table]) -> Table:
        return ctx


@pytest.fixture(autouse=True)
def no_garbage_collector() -> Iterator[None]:
    gc.collect()
    gc.disable()
    yield
    gc.enable()


def run_with_sync[T, U](runtime: Runtime, workflow: Chain[T, U], ctx: T) -> U:
    return runtime.run_sync(workflow, ctx)


def run_with_async[T, U](runtime: Runtime, workflow: Chain[T, U], ctx: T) -> U:
    return asyncio.run(runtime.run_async(workflow, ctx))


def run_with_blocking[T, U](runtime: Runtime, workflow: Chain[T, U], ctx: T) -> U:
    return runtime.run_blocking(workflow, ctx)


RUNS = [run_with_sync, run_with_async, run_with_blocking]


@pytest.mark.parametrize("run", RUNS)
@pytest.mark.parametrize("policy", [None, LANE, POOL], ids=["none", "lane", "pool"])
@pytest.mark.parametrize("child", [None, LANE], ids=["step", "child"])
def test_a_value_is_freed_once_the_step_that_received_it_is_done(
    run: Callable[[Runtime, Chain[int, bool], int], bool],
    policy: Policy | None,
    child: Policy | None,
) -> None:
    loaded = chain("w").use(Load).use(Summarise)
    after = chain("after").use(IsFreed)
    workflow = loaded.use(IsFreed if child is None else after.on(child)).build()

    with Runtime() as runtime:
        placed = workflow if policy is None else workflow.on(policy)
        assert run(runtime, placed, 1)


FAILING: dict[str, Chain[Table, Table]] = {
    "step": chain("w").use(Pass).use(Fail).build(),
    "child-on-a-lane": chain("w").use(Pass).use(chain("c").use(Fail).on(LANE)).build(),
    "fan-out": chain("w").use(stream_chain("s").stream(Rows).map(Fail)).build(),
    "async": chain("w").use(Pass).use(AsyncFail).build(),
    "async-fan-out": chain("w")
    .use(stream_chain("s").stream(Rows).map(AsyncFail))
    .build(),
}


def fail_with_sync(runtime: Runtime, workflow: Chain[Table, Table]) -> bool:
    with suppress(ValueError):
        runtime.run_sync(workflow, Table())
    return is_freed()


def fail_with_blocking(runtime: Runtime, workflow: Chain[Table, Table]) -> bool:
    with suppress(ValueError):
        runtime.run_blocking(workflow, Table())
    return is_freed()


def fail_with_async(runtime: Runtime, workflow: Chain[Table, Table]) -> bool:
    async def main() -> bool:
        with suppress(ValueError):
            await runtime.run_async(workflow, Table())
        return await asyncio.to_thread(is_freed)

    return asyncio.run(main())


@pytest.mark.parametrize("fail", [fail_with_sync, fail_with_async, fail_with_blocking])
@pytest.mark.parametrize(
    "policy",
    [None, LANE, POOL, AsyncPolicy("io", isolated=True)],
    ids=["none", "lane", "pool", "isolated"],
)
@pytest.mark.parametrize("name", FAILING)
def test_a_failed_run_frees_its_values_with_the_exception(
    fail: Callable[[Runtime, Chain[Table, Table]], bool],
    policy: Policy | None,
    name: str,
) -> None:
    workflow = FAILING[name] if policy is None else FAILING[name].on(policy)
    if fail is fail_with_sync and ("async" in name or isinstance(policy, AsyncPolicy)):
        pytest.skip("needs an event loop")

    with Runtime() as runtime:
        assert fail(runtime, workflow)


@pytest.mark.parametrize("policy", [None, LANE, POOL], ids=["none", "lane", "pool"])
def test_a_cancelled_run_frees_its_values(policy: Policy | None) -> None:
    class Hang(Interceptor[Table, Table]):
        input_type = Table
        output_type = Table

        async def enter(self, ctx: Table) -> Table:
            entered.set()
            await asyncio.Event().wait()
            return ctx

    entered = threading.Event()
    workflow = chain("w").use(Pass).use(Hang).build()

    async def main() -> bool:
        with suppress(TimeoutError):
            async with asyncio.timeout(None) as limit:
                run = runtime.run_async(
                    workflow if policy is None else workflow.on(policy), Table()
                )
                task = asyncio.create_task(run)
                del run
                await asyncio.to_thread(entered.wait, 5)
                limit.reschedule(0)
                await task
        del task
        return await asyncio.to_thread(is_freed)

    with Runtime() as runtime:
        assert asyncio.run(main())
