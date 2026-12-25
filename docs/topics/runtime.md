# Runtime

A chain is only a description. The `Runtime` is what brings it to life: it checks your chains, runs them,
and owns the threads and event loops that they run on. You'll usually have one per application.

```python
import asyncio

from py_interceptors import Interceptor, Runtime, chain


class Shout(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.upper()


class AskAround(Interceptor[str, str]):
    input_type = str
    output_type = str

    async def enter(self, ctx: str) -> str:
        await asyncio.sleep(0)  # stands in for a call to another service
        return f"{ctx}?"


shout = chain("shout").use(Shout).build()
ask = chain("ask").use(AskAround).use(Shout).build()
```

## Which method do I use?

| You are in | Your workflow | Use |
| --- | --- | --- |
| Sync code | Only has sync steps | `run_sync` |
| Sync code | Has async steps, or an `AsyncPolicy` | `run_blocking` |
| Async code | Anything | `await run_async` |

### `run_sync`

Runs everything on the thread that you call it from, apart from what you placed on a
[policy](policies.md).

```python
with Runtime() as runtime:
    print(runtime.run_sync(shout, "hello"))
    # => HELLO
```

### `run_async`

Runs any workflow. Async steps run on the event loop that you call it from.

```python
async def main() -> None:
    async with Runtime() as runtime:
        result = await runtime.run_async(ask, "hello")
        print(result)


asyncio.run(main())
# => HELLO?
```

### `run_blocking`

Runs any workflow from code that isn't async, such as a CLI command or a `def` route in FastAPI. We
start an event loop on a thread of our own, called `py-interceptors-default`, and run the workflow there.
Your thread waits for the result.

```python
with Runtime() as runtime:
    print(runtime.run_blocking(ask, "hello"))
    # => HELLO?
```

> [!WARNING]
> **Not from inside an event loop**
>
> Blocking a loop on its own work would never end, so `run_blocking` raises an `ExecutionError` when its
> thread is already running one. Use `await runtime.run_async(...)` there.

## Opening and closing

Use `with` in sync code, and `async with` in async code. There is nothing to start: we create a thread
the first time that a step needs it. When you leave the block, we shut down:

- Work that's already on one of our threads is finished
- A `run_blocking` call that's still going is cancelled. Its cleanups run, and its caller gets a
  `concurrent.futures.CancelledError`
- Our threads and event loops are stopped

If a `with` block doesn't fit your application, call `shutdown()` or `await shutdown_async()` yourself.

> [!NOTE]
> **`shutdown(wait=False)`**
>
> This returns without waiting for the threads. Cleanups that still need one may then not get
> to run.

You can use a runtime again after `shutdown()`. It starts new threads, so it needs another `shutdown()`.

## Compiling

`compile` checks a workflow without running it. It makes sure that:

- each step accepts what the previous one returns
- every [dependency](dependencies.md) can be found
- streams have everything they need
- a [policy](policies.md) name means the same thing everywhere in the workflow

It doesn't create any of your interceptors, and it doesn't start any threads.

```python
with Runtime() as runtime:
    # `initial` is what you are going to pass in
    plan = runtime.compile(shout, initial=str)

    print(plan.run_sync("hello"))
    # => HELLO
```

You get a `CompiledPlan`, which has `run_sync` and `run_async` methods, and knows its `input_spec`,
`output_spec` and whether it `is_async`.

The `run_*` methods on the runtime compile for you, and remember the result. So the reason to do it
yourself is to hear about problems early. Do it for every workflow when your application starts, like
we do in [Use it with FastAPI](../how-to/use-with-fastapi.md).

> [!TIP]
> **Reuse the chain object**
>
> We remember plans by the identity of the chain and the type of the payload. Two chains that look the
> same but were built separately are checked separately.

> [!TIP]
> **Is mypy confused by your payload?**
>
> For a bare list or dict, mypy may say `Cannot infer value of type parameter "TIn"`. Give the payload a
> name with an annotation, or use `runtime.compile(workflow).run_sync(...)`.

## Checking types at runtime

`compile` compares what your steps *say* they do. If a step returns something else, or if you used `Any`
somewhere, it can't see that. While you're trying things out, and in your tests, let us check the values
as well:

```python
class ParsePrice(Interceptor[str, int]):
    input_type = str
    output_type = int

    def enter(self, ctx: str) -> int:
        return ctx  # type: ignore[return-value]


with Runtime(check_types=True) as runtime:
    runtime.run_sync(chain("price").use(ParsePrice).build(), "12")
```

```text
ExecutionError: ParsePrice.enter returned str but declares output_type = int
```

This covers what `enter`, `stream` and `collect` receive and return, every item of a stream, what the
`error` of a stream returns, and the final result of each chain. A mismatch counts as a failure of the
step, so the `error` methods further out see it.

> [!NOTE]
> **Off by default**
>
> It adds work to every stage, and to every item of a stream. Generics are checked by their origin only:
> `list[int]` accepts any `list`.

## Cancellation

You can cancel `run_async` like anything else in asyncio. We stop the workflow, and call `cleanup` for
every step that had started, from the inside out. `leave` and `error` don't run.

```python
class SlowQuery(Interceptor[str, str]):
    input_type = str
    output_type = str

    async def enter(self, ctx: str) -> str:
        await asyncio.sleep(60)
        return ctx

    async def cleanup(self) -> None:
        print("connection returned")


async def main() -> None:
    async with Runtime() as runtime:
        try:
            async with asyncio.timeout(0.01):
                await runtime.run_async(chain("report").use(SlowQuery).build(), "sales")
        except TimeoutError:
            print("that took too long")


asyncio.run(main())
# => connection returned
# => that took too long
```

What can be interrupted depends on the step:

- **An async step** stops at the `await` that it's in, whichever loop it runs on.
- **A sync step on a thread** can't be stopped by anyone. We wait for it to return, start nothing new
  except cleanups, and then raise. So a timeout around slow blocking code fires late. If you need it on
  time, give the blocking call a timeout of its own.

Ctrl-C during `run_sync` or `run_blocking` does the same. Press it again to stop waiting.

## Context variables

A context variable that you set in `enter` can be seen by every step inside it, and by the step's own
`leave`, `error` and `cleanup`, whichever threads they run on. `ContextVar.reset` works there too, so you
can open a tracing span in `enter` and close it in `cleanup`.

Whether anyone *outside* of the chain sees the change isn't specified, so please don't rely on it.

## Running a workflow inside a step

A step can use the runtime as well. Such a run stands on its own: it has its own id in
[events](observability.md), and it doesn't see what the outer chains `.provide(...)`. Most of the time
you'll want to [nest the chain](chains.md#nesting-chains) instead. If you do need it, read
[Policies](policies.md#calling-the-runtime-from-a-step) first.
