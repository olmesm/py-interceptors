# Runtime and policies

`Runtime` compiles workflows, runs them, owns the threads and event loops that
policies need, and sends execution events to observers.

## Running workflows

`run_sync(...)` runs a workflow with no async steps and no `AsyncPolicy` on
the calling thread. On a plan that contains either, it raises
`ExecutionError`, which names the async step and the methods to use instead.

```python
with Runtime() as runtime:
    result = runtime.run_sync(workflow, payload)
```

`run_async(...)` runs any workflow from async code. Unplaced async steps run
on the caller's event loop.

```python
async with Runtime() as runtime:
    result = await runtime.run_async(workflow, payload)
```

`run_blocking(...)` runs any workflow from sync code that has no running
event loop, such as a sync `def` FastAPI route (Starlette calls those on a
worker thread), a CLI command, or a background worker thread. The workflow
runs on an event loop the runtime owns, in a thread named
`py-interceptors-default` that starts on the first call, and the calling
thread blocks until the result is ready. Stages under a `ThreadPolicy` or
`ThreadPoolPolicy` still run on that policy's threads. If the calling thread is
itself one of those, because a stage calls `run_blocking`, a sync chain under the
same policy runs right there instead of waiting for another worker.

```python
with Runtime() as runtime:
    result = runtime.run_blocking(workflow, payload)
```

Calling `run_blocking` from a thread that is already running an event loop
raises `ExecutionError`, because blocking that loop on its own work would
deadlock. Use `await runtime.run_async(...)` there.

## Lifecycle

Use `with Runtime() as runtime:` in sync code and
`async with Runtime() as runtime:` in async code. Leaving the block calls
`shutdown()` or `shutdown_async()`, which stops the runtime's event loop
threads, shuts down its thread lanes and pools, and clears the plan cache.
Work already on a lane or pool finishes. A `run_blocking` call still in progress
is cancelled: its cleanups run and its caller gets a
`concurrent.futures.CancelledError`.

Both take `wait=True` by default. With `wait=False` they return without joining
the threads, and cleanups that need a lane or pool may no longer get to run.
A runtime can be used again after `shutdown()`: it starts new threads, which
need another `shutdown()`.

There is no startup step. Thread lanes, pools and event loop threads are
created the first time a stage needs them. In a FastAPI app, open the runtime
in the lifespan and compile there so a broken workflow fails at startup:

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with Runtime() as runtime:
        runtime.compile(workflow, initial=Payload)
        app.state.runtime = runtime
        yield
```

[fastapi_pipeline.py](../examples/fastapi_pipeline.py) uses this lifespan
with an `async def` route that calls `run_async` and a `def` route that calls
`run_blocking`.

## Compilation and the plan cache

`compile(...)` validates a workflow and returns a `CompiledPlan`:

```python
plan = runtime.compile(workflow, initial=PayloadType)
result = await plan.run_async(payload)
```

Compilation checks that each step's `input_type` accepts the previous step's
output, that every interceptor has its metadata, that stream stages are
complete, that each policy name means one policy, and that every declared
dependency resolves. Failures raise `ValidationError` or one of its
`DependencyError` subclasses. It does not instantiate interceptors or start
any threads or event loops.

A plan has `run_sync(payload)` and `run_async(payload)`, both of which raise
`ExecutionError` when the payload's type does not match `input_spec`. It also
exposes `input_spec`, `output_spec` and `is_async`.

Plans are cached per `Runtime`, keyed by the identity of the chain object and
the `initial` type. `run_sync`, `run_async` and `run_blocking` compile with
`initial=type(payload)`, so the first run of a chain compiles it and later
runs with the same chain object and payload type reuse the plan. Two chains
that compare equal but were built separately compile separately, so build a
workflow once (at module level or at startup) and reuse that object.
`shutdown()` empties the cache.

mypy cannot always infer the payload type from a bare list or dict display, and
then reports `Cannot infer value of type parameter "TIn"`. Give the payload a
name with an annotation, or use `runtime.compile(workflow).run_sync(...)`, which
already knows the type.

## Checking types at runtime

`compile` compares declarations. It cannot see a step that returns something
other than what it declares, or what flows out of a step typed `object` or
`Any`. `Runtime(check_types=True)` checks the values too:

```python
with Runtime(check_types=True) as runtime:
    runtime.run_sync(workflow, payload)
```

```text
ExecutionError: ParsePrice.enter returned str but declares output_type = int
```

It checks what `enter`, `stream` and `collect` receive and return, each emitted
item, what a stream stage's `error` returns, and the value a chain ends with
after `leave` and `error`. A mismatch fails the stage, so outer `error` handlers
see it. Generics are checked by their origin only: `list[int]` accepts any
`list`.

It is off by default because it adds work to every stage, and to every item of a
fan-out. Turn it on in tests and while trying things out.

## Policies

| Policy | Where stages run |
| --- | --- |
| `ThreadPolicy("main")` | One runtime-owned thread, named `main_0`, shared by every chain in this runtime that uses the name `main`. It runs one stage at a time. |
| `ThreadPoolPolicy("api", workers=8)` | A runtime-owned pool of up to 8 threads (`api_0`, `api_1`, ...). One chain's stages run one after another; the pool runs several chains or stream items at once. |
| `AsyncPolicy()` | The event loop that is already running the workflow: the caller's loop under `run_async`, the runtime's loop under `run_blocking`. |
| `AsyncPolicy("io", isolated=True)` | A runtime-owned event loop on its own thread named `io`, shared by every chain in this runtime that uses that name. |

`AsyncPolicy("io")` without `isolated=True` runs on the current loop, the
same as `AsyncPolicy()`; the name only takes part in the conflict check
below. A workflow containing any `AsyncPolicy` must run with `run_async` or
`run_blocking`.

The constructors raise `ValueError` for an empty name, for `workers` below 1,
and for `isolated=True` without a name.

Within one workflow a name must always mean the same policy. Using
`ThreadPoolPolicy("io", workers=4)` and `AsyncPolicy("io", isolated=True)` in
one workflow makes `compile` raise
`ValidationError: Policy 'io' has conflicting declarations: ...`. Pools are
shared across workflows in one runtime, so running a second workflow that
declares an existing pool name with a different `workers` count raises
`ExecutionError`.

Policy inheritance is lexical. A `Chain` or `StreamChain` without its own
`.on(...)` inherits the policy of the chain that contains it. A child that
declares a policy uses it for itself and everything nested in it, and the
parent continues on its own policy after the child returns.

## Nesting policies

Policies nest in any combination and depth, and a chain may return to a policy
further out: lane A, then a pool, then lane A again. Chains running at the same
time may take the same lanes and pools in different orders.

This works because a worker never waits for another worker. A sync chain that
stays on one thread policy runs there from start to finish. A chain with a child
on another policy gives its worker back between stages, so stages of other
chains can run on the lane in between. Do not rely on a lane as a lock around a
whole chain unless all of the chain stays on that lane.

Three things cannot work, and each says so:

| You write | You get | Do this instead |
| --- | --- | --- |
| `run_sync` on a chain with an async step or an `AsyncPolicy` | `ExecutionError` naming the step | `run_blocking(...)` from sync code, `await run_async(...)` from async code |
| A stage that blocks on a run which needs another worker of the lane the stage is on, because the chain is async or is started from another thread | `ExecutionError` at once, not a deadlock | Nest the chain with `.use(...)`, or give it another policy |
| An async step under a thread policy that opens a client in `enter` and uses it in a later stage | `PlacementWarning` from `compile` | See [Async steps under a thread policy](#async-steps-under-a-thread-policy) |

A stage may call `run_sync` or `run_blocking` for a sync chain on its own lane or
pool: the chain runs on the worker the stage already has, so the pool's limit
holds and nothing waits. Nesting with `.use(...)` does the same and needs no call.

The second check covers the wait it can prove: one call path that holds every
worker of the lane or pool. When several stages each hold a worker of one pool and
each block on a run that needs another, because its chain is async or it was
started from another thread, they can still use the pool up between them and
wait forever. Nesting with `.use(...)` avoids this. A second pool does too, but it
has a limit of its own, so do not split a pool whose size protects something.

### Holding something scarce across a child

A chain with a child on another policy gives its worker back while the child
runs. If a step takes a lock or a connection in `enter` and gives it back in a
later stage, other runs can fill the lane or pool with stages that block on that
same lock or connection. The run that holds it then finds no worker to release it
on, and all of them wait forever. To avoid this, do one of these:

- keep the step and everything inside it on one thread policy, so the run keeps
  its worker until it has released
- take it in an `async` stage under `AsyncPolicy()`, where waiting occupies no
  worker
- give the blocking call a timeout

## Placement examples

Thread names in the last column are what `ExecutionEvent.thread` reports for
these policies.

| Parent policy | Child policy | Child contains | Where child runs |
| --- | --- | --- | --- |
| none | none | sync steps | caller thread |
| none | none | async steps | caller's event loop; use `run_async(...)` |
| `ThreadPolicy("A")` | none | sync steps | thread lane `A` (`A_0`) |
| `ThreadPolicy("A")` | none | async steps | thread lane `A`, one `asyncio.run` per stage (see below) |
| `ThreadPolicy("A")` | `AsyncPolicy()` | async steps | caller's event loop, then the parent resumes on lane `A` |
| `ThreadPolicy("A")` | `ThreadPoolPolicy("pool", workers=4)` | sync steps | pool `pool`, then the parent resumes on lane `A` |
| `ThreadPolicy("A")` | `ThreadPolicy("B")` containing a chain on `ThreadPolicy("A")` | sync steps | lane `B`, with the innermost chain back on lane `A` |
| `ThreadPoolPolicy("pool", workers=4)` | none | sync steps | pool `pool` |
| `ThreadPoolPolicy("pool", workers=4)` | `AsyncPolicy()` | async steps | caller's event loop |
| `AsyncPolicy()` | none | sync steps | caller's event loop thread; blocking work here stalls the loop |
| `AsyncPolicy()` | `ThreadPoolPolicy("pool", workers=4)` | sync steps | pool `pool` |
| `AsyncPolicy("io", isolated=True)` | none | async steps | the `io` event loop thread |
| `AsyncPolicy("io", isolated=True)` | `ThreadPoolPolicy("pool", workers=4)` | sync steps | pool `pool` |

## Async steps under a thread policy

An async interceptor in a chain under `ThreadPolicy` or `ThreadPoolPolicy`
runs on that policy's thread, and each of its async stages gets an event loop of
its own. This keeps thread affinity, with two costs:

- The lane is blocked while the stage's coroutine runs, so a slow `await`
  holds up every other chain on that lane.
- `enter`, `leave`, `error` and `cleanup` of one interceptor run on different
  event loops. An object bound to a loop, such as an `httpx.AsyncClient`, an
  `asyncio.Lock` or a database connection pool, created in `enter` cannot be
  used in the others.

`compile` issues a `PlacementWarning` for an interceptor with two or more async
stages under a thread policy, since that is where the second cost bites. If the
stages share nothing bound to a loop, silence it:

```python
import warnings

from py_interceptors import PlacementWarning

warnings.filterwarnings("ignore", category=PlacementWarning)
```

Use `"error"` in place of `"ignore"` to make `compile` reject such chains.

For async IO inside a thread-affined workflow, put the async steps in a child
chain with `.on(AsyncPolicy())`. The child then runs on the caller's event
loop and the parent resumes on its lane afterwards:

```python
import asyncio
from collections import Counter

from py_interceptors import AsyncPolicy, Interceptor, Runtime, ThreadPolicy, chain

CONTINENTS = {"Paris": "Europe", "Lima": "South America", "Rome": "Europe"}


class SplitCities(Interceptor[str, list[str]]):
    input_type = str
    output_type = list[str]

    def enter(self, ctx: str) -> list[str]:
        return ctx.split(",")


class LookUpContinents(Interceptor[list[str], list[str]]):
    input_type = list[str]
    output_type = list[str]

    async def enter(self, ctx: list[str]) -> list[str]:
        await asyncio.sleep(0)  # stands in for an HTTP call
        return [CONTINENTS[city] for city in ctx]


class CountContinents(Interceptor[list[str], dict[str, int]]):
    input_type = list[str]
    output_type = dict[str, int]

    def enter(self, ctx: list[str]) -> dict[str, int]:
        return dict(Counter(ctx))


lookup = chain("lookup").use(LookUpContinents).on(AsyncPolicy()).build()

workflow = (
    chain("continents")
    .use(SplitCities)
    .use(lookup)
    .use(CountContinents)
    .on(ThreadPolicy("main"))
    .build()
)


async def main() -> None:
    async with Runtime() as runtime:
        print(await runtime.run_async(workflow, "Paris,Lima,Rome"))
        # {'Europe': 2, 'South America': 1}


asyncio.run(main())
```

`SplitCities` and `CountContinents` run on `main_0`; `LookUpContinents` runs
on the thread that called `asyncio.run`.
[cities_countries_continents.py](../examples/cities_countries_continents.py)
uses the same `ThreadPolicy("main") -> AsyncPolicy() -> ThreadPolicy("main")`
shape around a stream stage.

## Cancellation

Cancelling a `run_async` call, directly or through `asyncio.timeout`, stops the
workflow and runs `cleanup` for every step that had started, innermost first.
`leave` and `error` do not run, and the caller gets the `CancelledError`. The
items of a fan-out are cancelled the same way when one of them fails.

- An async stage is interrupted at its current `await`, on whichever loop it
  runs.
- A sync stage on a lane or pool cannot be interrupted. The run waits for that
  stage to return, starts no further stage except cleanups, and then raises. A
  timeout around slow blocking work therefore fires late.
- Interrupting `run_sync` or `run_blocking` with Ctrl-C does the same. A second
  Ctrl-C stops waiting.

## Context variables

A context variable set in `enter` is visible to every step after it in the same
chain, to everything nested in those steps, and to the interceptor's own `leave`,
`error` and `cleanup`, whichever policies they run under. `ContextVar.reset` works
there too, so a tracing span opened in `enter` can be closed in `cleanup`.
Whether a change is visible outside the chain that made it is not specified.

## Stream fan-out concurrency

A stream stage runs its mapped chain once per emitted item. How many items run
at the same time depends on the policy of the mapped chain, which is its own
`.on(...)` or the policy it inherits from the stream chain and its ancestors:

| Mapped chain policy | Items at a time |
| --- | --- |
| none, sync steps | one |
| none, async steps (`run_async`) | all of them |
| `ThreadPolicy` | one, on the lane |
| `ThreadPoolPolicy(workers=n)` | up to `n` |
| `AsyncPolicy()` or an isolated `AsyncPolicy` | all of them |

Results reach `collect` in the order `stream` emitted the items, whatever
order they finished in.

Under a pool, when the stream stage itself already runs on a worker of that
pool (for example because a parent chain is on the same pool), that worker
processes items too, so nested stream stages on one pool do not wait for a free
worker.

When an item fails:

- On a pool, under `run_sync` or when the whole stage is sync and runs on that
  pool: workers stop taking new items, items already running finish, and the
  first exception is raised.
- Otherwise the remaining items are [cancelled](#cancellation). A single failure
  is raised as it is; if several items fail before the cancellation reaches
  them, they are raised together as an `ExceptionGroup`.

In both cases the exception goes to the stream interceptor's `error` method;
see [Stream interceptors](stream-interceptors.md).
[external_api_fanout.py](../examples/external_api_fanout.py) fans out async
calls on an isolated `AsyncPolicy`.
