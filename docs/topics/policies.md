# Policies

## What are policies for?

Some code has to run on one particular thread. Some code blocks, and shouldn't hold up everything else.
And some code is async, and needs an event loop. A policy says which of those a chain is, so that your
steps don't have to.

```python
from py_interceptors import AsyncPolicy, ThreadPolicy, ThreadPoolPolicy

# One thread of its own, that does one thing at a time
gui = ThreadPolicy("gui")

# Up to 8 threads that share the work
database = ThreadPoolPolicy("database", workers=8)

# The event loop that's already running
here = AsyncPolicy()

# An event loop on a thread of its own
api = AsyncPolicy("api", isolated=True)
```

You place a chain with `.on(...)`:

```python
import threading

from py_interceptors import Interceptor, Runtime, chain


class WhereAmI(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        print(f"{ctx} on {threading.current_thread().name}")
        return ctx


with Runtime() as runtime:
    runtime.run_sync(chain("work").use(WhereAmI).on(gui).build(), "hello")
    # => hello on gui_0
```

## Where should this step run?

| Your step | Policy |
| --- | --- |
| Is quick, and only computes something | None. It runs where its parent runs |
| Blocks on a file, a database driver or a `requests` call | `ThreadPoolPolicy` |
| Uses something that must stay on one thread, like a SQLite connection or a GUI toolkit | `ThreadPolicy` |
| Is async | `AsyncPolicy()`, or none if you use `run_async` |
| Is async, and shouldn't share a loop with your web server | `AsyncPolicy(..., isolated=True)` |

> [!TIP]
> **Start without one**
>
> You can always add a policy later, and your steps won't notice. A workflow without policies is the
> easiest one to debug.

## Names are shared

A policy is found by its name. Every chain in a runtime that uses `ThreadPolicy("gui")` runs on the same
thread, and a pool called `database` is one pool, however many chains use it. That's what makes
`workers=8` a limit that you can rely on.

It also means that a name can only mean one thing:

```python
workflow = (
    chain("work")
    .use(chain("inner").use(WhereAmI).on(ThreadPoolPolicy("io", workers=4)).build())
    .on(ThreadPolicy("io"))
    .build()
)

with Runtime() as runtime:
    runtime.compile(workflow)
```

```text
ValidationError: Policy 'io' has conflicting declarations: ThreadPolicy(name='io') and ThreadPoolPolicy(name='io', workers=4)
```

If two *separate* workflows disagree about the number of workers, the second one gets an
`ExecutionError` when it runs.

`AsyncPolicy("io")` without `isolated=True` is the same as `AsyncPolicy()`. Its name only takes part in
this check.

## Nesting policies

A chain without a policy uses the one of the chain that it's in. A chain with a policy uses its own, for
itself and for everything inside it. When it's done, its parent goes on where it was.

You can nest policies in any combination and as deep as you like. Going back to an earlier one is fine
too. Here, a chain on a thread hands over to the event loop in the middle:

```python
import asyncio
from collections import Counter

CONTINENTS = {"Paris": "Europe", "Lima": "South America", "Rome": "Europe"}


class SplitCities(Interceptor[str, list[str]]):
    input_type = str
    output_type = list[str]

    def enter(self, ctx: str) -> list[str]:
        print(f"split on {threading.current_thread().name}")
        return ctx.split(",")


class LookUpContinents(Interceptor[list[str], list[str]]):
    input_type = list[str]
    output_type = list[str]

    async def enter(self, ctx: list[str]) -> list[str]:
        print(f"look up on {threading.current_thread().name}")
        await asyncio.sleep(0)  # stands in for an HTTP call
        return [CONTINENTS[city] for city in ctx]


class CountContinents(Interceptor[list[str], dict[str, int]]):
    input_type = list[str]
    output_type = dict[str, int]

    def enter(self, ctx: list[str]) -> dict[str, int]:
        print(f"count on {threading.current_thread().name}")
        return dict(Counter(ctx))


workflow = (
    chain("continents")
    .use(SplitCities)
    .use(chain("look up").use(LookUpContinents).on(AsyncPolicy()).build())
    .use(CountContinents)
    .on(ThreadPolicy("main"))
    .build()
)


async def main() -> None:
    async with Runtime() as runtime:
        result = await runtime.run_async(workflow, "Paris,Lima,Rome")
        print(result)


asyncio.run(main())
# => split on main_0
# => look up on MainThread
# => count on main_0
# => {'Europe': 2, 'South America': 1}
```

```mermaid
sequenceDiagram
    participant caller as the caller's event loop
    participant main as thread main_0
    caller->>main: SplitCities
    main->>caller: LookUpContinents
    caller->>main: CountContinents
    main->>caller: result
```

### How it works

A worker never waits for another worker. That's why nesting can't end in a deadlock, and it has a
consequence that's good to know about:

- **A sync chain that stays on one policy** keeps its worker from start to finish.
- **A chain with a child on another policy** gives its worker back while the child runs, so that others
  can use it. On a pool, it may continue on a different worker.

> [!WARNING]
> **A thread is not a lock**
>
> If a chain on a `ThreadPolicy` has a child somewhere else, other chains can run on that thread in the
> meantime. Keep the whole chain on the thread if nobody may come in between, or use a real lock.

### Where will it run?

| Parent | Child | Child has | Child runs on |
| --- | --- | --- | --- |
| None | None | Sync steps | The caller's thread |
| None | None | Async steps | The caller's event loop, with `run_async` |
| `ThreadPolicy("A")` | None | Sync steps | Thread `A_0` |
| `ThreadPolicy("A")` | None | Async steps | Thread `A_0`, with a new event loop for every stage. [See below](#async-steps-under-a-thread-policy) |
| `ThreadPolicy("A")` | `AsyncPolicy()` | Async steps | The caller's event loop |
| `ThreadPolicy("A")` | `ThreadPoolPolicy("pool", workers=4)` | Sync steps | A `pool` thread |
| `ThreadPoolPolicy("pool", workers=4)` | None | Sync steps | A `pool` thread |
| `ThreadPoolPolicy("pool", workers=4)` | `AsyncPolicy()` | Async steps | The caller's event loop |
| `AsyncPolicy()` | None | Sync steps | The event loop's thread. Blocking here holds up the loop |
| `AsyncPolicy()` | `ThreadPoolPolicy("pool", workers=4)` | Sync steps | A `pool` thread |
| `AsyncPolicy("io", isolated=True)` | None | Async steps | The `io` event loop |
| `AsyncPolicy("io", isolated=True)` | `ThreadPoolPolicy("pool", workers=4)` | Sync steps | A `pool` thread |

With `run_blocking`, "the caller's event loop" is the one that we run for you. The number of items that a
stream handles at the same time depends on the policy too. See
[Streams](streams.md#how-many-items-at-a-time).

## Async steps under a thread policy

This works, and it keeps the step on its thread. But every async stage gets an event loop of its own,
which has two consequences:

- The thread is busy until the stage is done, even while it's only waiting.
- `enter` and `cleanup` run on *different* event loops. An `httpx.AsyncClient`, an `asyncio.Lock` or a
  connection pool that you open in one of them won't work in the other.

The second one is hard to spot, so we warn you when a step has two or more async stages under a thread
policy:

```python
class CallApi(Interceptor[str, str]):
    input_type = str
    output_type = str

    async def enter(self, ctx: str) -> str:
        return ctx

    async def cleanup(self) -> None: ...


with Runtime() as runtime:
    runtime.compile(chain("call").use(CallApi).on(ThreadPolicy("main")).build())
```

```text
PlacementWarning: CallApi in call has async enter and cleanup under ThreadPolicy('main'), where every async stage gets its own event loop. A client, lock or connection opened in enter will not work in cleanup. Put the step in a child chain with .on(AsyncPolicy()), or with .on(AsyncPolicy('io', isolated=True)) to keep it off the caller's loop. If its stages share nothing like that, silence this with warnings.filterwarnings('ignore', category=PlacementWarning).
```

It's a warning and not an error, because it's fine if your stages share nothing like that. In that case,
silence it. If you'd rather never see it in production, use `"error"` instead of `"ignore"`:

```python
import warnings

from py_interceptors import PlacementWarning

warnings.filterwarnings("ignore", category=PlacementWarning)
```

## Calling the runtime from a step

Nesting a chain with `.use(...)` never blocks a worker, so prefer that. When a step has to decide *at
runtime* what to run, it can call the runtime itself. These are the things to know:

- **A sync chain on the policy that you're already on** runs right there, on the same worker. This goes
  for `run_sync` and for `run_blocking`, so the limit of your pool still holds.
- **Anything that needs *another* worker** of a pool can get stuck when the pool is full. If we can
  prove that it would wait forever, you get an `ExecutionError` right away.

> [!WARNING]
> **We can't prove all of them**
>
> Say that every worker of a pool is running a step, and each of those steps blocks on a run that needs
> one more worker, because its chain is async or was started from another thread. Together they wait
> forever, and no single one of them is to blame. Nest the chain, or give it a pool of its own. Don't
> split a pool whose size protects something, though: the second pool comes with a limit of its own.

### Two chains at the same time

An async step can start several runs and wait for all of them:

```python
class Double(Interceptor[int, int]):
    input_type = int
    output_type = int

    def enter(self, ctx: int) -> int:
        return ctx * 2


on_database = chain("double").use(Double).on(database).build()


class Both(Interceptor[int, int]):
    input_type = int
    output_type = int

    runtime: Runtime

    async def enter(self, ctx: int) -> int:
        first, second = await asyncio.gather(
            self.runtime.run_async(on_database, ctx),
            self.runtime.run_async(on_database, ctx + 1),
        )
        return first + second


with Runtime() as runtime:
    workflow = chain("both").provide(runtime=runtime).use(Both).build()
    print(runtime.run_blocking(workflow, 1))
    # => 6
```

> [!NOTE]
> **Keep the outer step off that pool**
>
> If `Both` were on `database` itself, the two runs would use the worker that it already has, one after
> the other. The result is the same, but you'd gain nothing.

## Holding something scarce across a child

There is one more way to get stuck, and we can't detect it. It takes three things: a step takes a lock
or a connection in `enter`, it gives it back in a later stage, and there is a child on another policy in
between.

While the child runs, the worker goes to someone else. If enough others now block on that same lock,
they fill the pool, and the step that could release it never gets a worker. Any of these prevents it:

- Keep the step and everything inside it on one thread policy, so that it keeps its worker
- Take the lock in an `async` step under `AsyncPolicy()`, where waiting doesn't occupy a worker
- Give the blocking call a timeout
