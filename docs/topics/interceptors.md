# Interceptors

## What are interceptors for?

An interceptor is one step of a workflow. It takes one value, returns one value, and can wrap
everything that comes after it. If you're familiar with middleware, you can think of an interceptor as
a middleware that's split into its parts: one method for the way in, and others for the way out.

```python
from dataclasses import dataclass

from py_interceptors import Interceptor


@dataclass
class Order:
    item: str
    total: float


class AddTax(Interceptor[Order, Order]):
    input_type = Order
    output_type = Order

    def enter(self, ctx: Order) -> Order:
        return Order(ctx.item, ctx.total * 1.2)
```

`input_type` and `output_type` are required. You can set them on the class, or inherit them from a base
class of your own.

## The four methods

All of them are optional, and any of them may be `async def`.

| Method | When it runs | What it's good for | If you leave it out |
| --- | --- | --- | --- |
| `enter(ctx)` | On the way in, in chain order | The work itself | `ctx` passes through |
| `leave(ctx)` | On the way out, in reverse order, after a success | Timing, decorating a response | `ctx` passes through |
| `error(ctx, err)` | On the way out, in reverse order, after a failure | Translating or recovering from errors | `err` is raised again |
| `cleanup()` | Last, however the step ended | Giving back what `enter` took | Nothing happens |

Here is the order for a chain of two interceptors:

```mermaid
flowchart LR
    subgraph in [the way in]
        OE[Outer.enter] --> IE[Inner.enter]
    end
    subgraph out [the way out]
        IL[Inner.leave] --> IC[Inner.cleanup] --> OL[Outer.leave] --> OC[Outer.cleanup]
    end
    IE --> IL
```

And here it is in code:

```python
from py_interceptors import Runtime, chain


class Outer(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        print("Outer.enter")
        return ctx

    def leave(self, ctx: str) -> str:
        print("Outer.leave")
        return ctx

    def cleanup(self) -> None:
        print("Outer.cleanup")


class Inner(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        print("Inner.enter")
        return ctx

    def leave(self, ctx: str) -> str:
        print("Inner.leave")
        return ctx

    def cleanup(self) -> None:
        print("Inner.cleanup")


with Runtime() as runtime:
    runtime.run_sync(chain("trace").use(Outer).use(Inner).build(), "hello")
    # => Outer.enter
    # => Inner.enter
    # => Inner.leave
    # => Inner.cleanup
    # => Outer.leave
    # => Outer.cleanup
```

> [!WARNING]
> **`leave` sees the chain's value, not your own**
>
> `ctx` in `leave` and `error` is whatever the chain holds at that point. If a later step turned your
> `Order` into a `Receipt`, then `leave` gets the `Receipt`. What the last `leave` or `error` returns
> is the result of the chain, so it must be of the type that the chain promises.
> [Checking types at runtime](runtime.md#checking-types-at-runtime) verifies it for you.

For what happens when something goes wrong, see the [Error Handling guide](error-handling.md).

## Sharing state between methods

We create a new instance of your class for every run. The methods of one run share `self`, and nothing
on `self` carries over to the next one. That makes `self` a safe place for things like a start time:

```python
import time


class Timer(Interceptor[Order, Order]):
    input_type = Order
    output_type = Order

    # The underscore tells us that this is yours, and not a dependency
    _started: float = 0.0

    def enter(self, ctx: Order) -> Order:
        self._started = time.perf_counter()
        return ctx

    def leave(self, ctx: Order) -> Order:
        print(f"{ctx.item} took {time.perf_counter() - self._started:.0f}s")
        return ctx


with Runtime() as runtime:
    runtime.run_sync(chain("order").use(Timer).use(AddTax).build(), Order("tea", 2.0))
    # => tea took 0s
```

Because we create the instance, your class must be constructible without arguments. If it isn't, the
step fails with an `ExecutionError`. When it needs a client or a logger, declare a
[dependency](dependencies.md).

## Cleaning up

`cleanup` is the `finally` of a step. Once `enter` has been called, `cleanup` is called exactly once,
right after the step's own `leave` or `error`, and before the next step outward unwinds.

```python
class Connection:
    def __init__(self, pool: "Pool") -> None:
        self.pool = pool


class Pool:
    def acquire(self) -> Connection:
        print("acquired")
        return Connection(self)

    def release(self, connection: Connection) -> None:
        print("released")


class WithConnection(Interceptor[Order, Order]):
    input_type = Order
    output_type = Order

    pool: Pool  # a dependency
    _connection: Connection | None = None

    def enter(self, ctx: Order) -> Order:
        self._connection = self.pool.acquire()
        return ctx

    def cleanup(self) -> None:
        # `acquire` may have raised, in which case there is nothing to release
        if self._connection is not None:
            self.pool.release(self._connection)


with Runtime() as runtime:
    runtime.run_sync(
        chain("order").use(WithConnection, pool=Pool()).use(AddTax).build(),
        Order("tea", 2.0),
    )
    # => acquired
    # => released
```

### Why not use `leave` and `error`?

Because neither of them is certain to run. When `enter` itself raises, only `cleanup` is called. The
same goes for a run that was [cancelled](runtime.md#cancellation): `leave` and `error` are skipped, and
`cleanup` is not.

### When `cleanup` fails

`cleanup` can't change the result: it gets no `ctx`, and we ignore what it returns. If it raises:

- in a run that was succeeding, its exception becomes the failure, and the `error` methods further out
  see it
- in a run that had already failed or been cancelled, you get the original exception, with the new one
  added to it as a note

The remaining cleanups run either way.

> [!WARNING]
> **Keep cleanups short**
>
> A cancellation can't interrupt a `cleanup` that has started, so the caller waits for it.

> [!WARNING]
> **Open and close task-bound objects in one method**
>
> An `async def cleanup` may run in a different task from `enter`. Things like `asyncio.timeout()`, a
> `TaskGroup` or an anyio cancel scope belong to one task, so open and close them within a single
> method.

## Names

Observers and error notes call a step by its class name. If you'd like something friendlier, set `name`
to a string that isn't empty:

```python
class ApplyDiscount(Interceptor[Order, Order]):
    name = "apply-discount"
    input_type = Order
    output_type = Order
```

## What next?

- Put interceptors together with [chains](chains.md)
- Work on many items at once with [streams](streams.md)
