# Interceptor lifecycle

`Interceptor` is the one-in, one-out workflow step. Each interceptor declares
the type it accepts and the type it returns.

```python
class AddTax(Interceptor[Order, Order]):
    name = "add-tax"
    input_type = Order
    output_type = Order

    def enter(self, ctx: Order) -> Order:
        ...

    def leave(self, ctx: Order) -> Order:
        ...

    def error(self, ctx: Order, err: Exception) -> Order:
        ...

    def cleanup(self) -> None:
        ...
```

All four methods are optional. The defaults return `ctx` unchanged from
`enter` and `leave`, re-raise `err` from `error`, and do nothing in `cleanup`.
Any of them may be
`async def`; a chain that contains an async method must run with
`run_async(...)` or `run_blocking(...)`.

The runtime creates a new instance of the class each time the chain runs, so
the methods of one run share `self`, and nothing on `self` carries over to the
next run. The class must be constructible with no arguments; if `cls()` raises,
that step fails with `ExecutionError` and the steps before it unwind as usual.
Collaborators are injected as attributes instead (see
[Dependencies](dependencies.md)).

## Enter and leave order

`enter` runs in chain order. Each interceptor whose `enter` returns is pushed
onto a stack. When the forward path completes, `leave` runs in reverse order:

```python
workflow = (
    chain("trace")
    .use(Outer)
    .use(Inner)
    .build()
)

# Execution order:
# Outer.enter
# Inner.enter
# Inner.leave
# Outer.leave
```

The innermost `leave` receives the value the forward path ended with. Each
`leave` returns the value for the next outer interceptor. That makes `leave`
the place for work that wraps the inner steps:

- timing and tracing
- response decoration
- final normalization before returning to the caller

So `ctx` in `leave` and `error` is the chain's value at that point. When later
steps change the type, it is not the step's own `output_type`, and what the
last `leave` or `error` returns must be the type the chain promises.
[`check_types`](runtime-and-policies.md#checking-types-at-runtime) verifies it.

## Error handling

`leave` and `error` run only for interceptors whose `enter` returned. If an
`enter` raises, that interceptor's own `leave` and `error` do not run; the
runtime calls `error(ctx, err)` on the interceptors already on the stack, in
reverse order.

- If an `error` handler returns a value, the error is handled. The value
  becomes the context, and the remaining outer interceptors run `leave`.
- If an `error` handler raises, the raised exception becomes the error passed
  to the next outer interceptor's `error`.
- If a `leave` raises, the remaining outer interceptors switch to `error`.

If no handler recovers, the last exception propagates to the caller of
`run_sync`, `run_async` or `run_blocking`.

## Cleanup

`cleanup()` is the `finally` of a step. Once `enter` has been called, `cleanup`
is called exactly once, right after that step's own `leave` or `error` and
before the next outer interceptor unwinds. It also runs when `enter` itself
raised, and when the run was cancelled, in which case `leave` and `error` are
skipped.

```python
class WithConnection(Interceptor[Order, Order]):
    input_type = Order
    output_type = Order

    pool: Pool  # a dependency
    _connection: Connection | None = None

    async def enter(self, ctx: Order) -> Order:
        self._connection = await self.pool.acquire()
        return ctx

    async def cleanup(self) -> None:
        if self._connection is not None:
            await self.pool.release(self._connection)
```

Guard against a half-finished `enter`, as above: `cleanup` also runs when
`acquire()` raised. The underscore keeps `_connection` from being read as a
[dependency](dependencies.md#what-counts-as-a-dependency).

`cleanup` takes no `ctx` and its return value is ignored, so it cannot change
the result. If it raises:

- in a run that was succeeding, its exception becomes the failure, which outer
  `error` handlers see
- in a run that had already failed or been cancelled, the original exception is
  kept and the new one is added to it as a note

The remaining cleanups run either way.

A cancellation cannot interrupt a `cleanup` that has started, so keep it short:
the caller waits for it. An `async def cleanup` may run in a different task from
`enter`. Objects tied to one task, such as `asyncio.timeout()`, a `TaskGroup` or
an anyio cancel scope, must be opened and closed within a single method.

## Names and metadata

An interceptor may set `name`. Observers and exception notes use it, or the
class name when it is unset. A `name` that is set must be a non-empty string;
otherwise `compile` raises `ValidationError`.

`input_type` and `output_type` are required. They may be set on the class or
inherited from a base class of your own; the `object` defaults on
`Interceptor` itself do not count. `compile` raises `ValidationError` when one
is missing, and also when an item's `input_type` does not accept the previous
item's output.

## Composition

```python
workflow = (
    chain("orders")
    .use(ParseOrder)
    .use(AddTax)
    .use(SaveOrder)
    .build()
)
```

`.use(...)` accepts an interceptor class, another `Chain`, or a
`StreamChain`. A nested chain runs as one step: its interceptors enter and
leave inside the parent's position, and its own `.on(...)` and
`.provide(...)` apply to it and its descendants. Chains are immutable;
`.use`, `.on` and `.provide` return a new chain, and `.build()` returns the
chain unchanged.

`Chain[...]` and `StreamChain[...]` can be constructed directly when you
write the type parameters yourself:

```python
workflow = Chain[str, int]("parse").use(ParseInt)
```

Every chain and stream chain needs a non-empty name. An empty name raises
`ValueError` when the chain is constructed, whether through `chain(...)`,
`stream_chain(...)`, `Chain(...)` or `StreamChain(...)`.
