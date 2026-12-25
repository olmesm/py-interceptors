# Error Handling

There are two kinds of errors: the ones your steps raise, and the ones we raise because a workflow
can't work the way it's written. Let's look at yours first.

## When a step fails

Once a step fails, the workflow turns around. Every step whose `enter` had returned gets
`error(ctx, err)`, starting from the innermost one. The step that failed doesn't get to handle its own
error.

```mermaid
flowchart LR
    AE[A.enter] --> BE[B.enter] --> CE[C.enter fails]
    CE --> CC[C.cleanup] --> BX[B.error] --> BC[B.cleanup] --> AX[A.error] --> AC[A.cleanup]
```

An `error` method has two choices: raise, or recover.

### Translating an error

Raise a different exception, and the next step outward gets that one instead. This is a good way to
keep the details of a database driver out of your API:

```python
from py_interceptors import Interceptor, Runtime, chain


class NotFound(Exception):
    pass


class TranslateErrors(Interceptor[int, int]):
    input_type = int
    output_type = int

    def error(self, ctx: int, err: Exception) -> int:
        if isinstance(err, KeyError):
            raise NotFound(f"no stock for item {ctx}") from err
        # Anything we don't know goes on unchanged
        raise err


class LookUpStock(Interceptor[int, int]):
    input_type = int
    output_type = int

    def enter(self, ctx: int) -> int:
        return {1: 12, 2: 3}[ctx]


stock = chain("stock").use(TranslateErrors).use(LookUpStock).build()

with Runtime() as runtime:
    try:
        runtime.run_sync(stock, 9)
    except NotFound as err:
        print(err)
        # => no stock for item 9
```

### Recovering from an error

Return a value, and the error is handled. The value takes the place of the one that never came, and the
steps further out go on with `leave` as if nothing had happened:

```python
class AssumeNoStock(Interceptor[int, int]):
    input_type = int
    output_type = int

    def error(self, ctx: int, err: Exception) -> int:
        if isinstance(err, KeyError):
            return 0
        raise err


with Runtime() as runtime:
    print(
        runtime.run_sync(chain("stock").use(AssumeNoStock).use(LookUpStock).build(), 9)
    )
    # => 0
```

> [!NOTE]
> **A failing `leave` counts too**
>
> If a `leave` raises, the steps further out get `error`, just as if the failure had happened on the
> way in.

If nobody recovers, the last exception is raised from `run_sync`, `run_async` or `run_blocking`.

## Finding out where it happened

We add a note to an exception for every stage that it passes through. Python prints them under the
traceback, so that you can see which chain and which step it came from:

```python
with Runtime() as runtime:
    try:
        runtime.run_sync(chain("stock").use(LookUpStock).build(), 9)
    except KeyError as err:
        print(err.__notes__[0])
        # => py_interceptors chain='stock' path=('stock',) step='LookUpStock' stage='enter' policy=None
```

It's still the same exception object. We don't wrap it, so your `except` clauses work the way they
always have.

## When many items fail

In a [stream](streams.md), several items can fail at the same time. What you get then depends on where
they run:

- **One failure** is always raised as it is.
- **Several failures on a pool**: the first one is raised, if you used `run_sync` or if the whole stage
  is sync and on that pool.
- **Several failures otherwise**: they are raised together, as an `ExceptionGroup`.

They go to the `error` method of the `StreamInterceptor` first. If bad items are something you expect,
it's often nicer to return them as values. The [CSV import example](../../examples/csv_import_pipeline.py)
does that, with `AcceptedRow | RejectedRow`.

## The errors we raise

All of them can be imported from `py_interceptors`.

| Error | What it means | Raised by |
| --- | --- | --- |
| `ValidationError` | The workflow doesn't fit together | `compile`, and every `run_*` method, before anything runs |
| `DependencyError` | A dependency can't be resolved. It's a `ValidationError`, and has [four subclasses](dependencies.md#when-it-doesnt-resolve) | `.use(...)` and `compile` |
| `ExecutionError` | The workflow is valid, but can't run the way you asked | `run_*`, for example `run_sync` with an async step |
| `PlacementWarning` | It will run, but probably not the way you want. See [Policies](policies.md#async-steps-under-a-thread-policy) | `compile` |

We try to say what to do next. This is what you get when you use `run_sync` for a chain with an async
step:

```python
class CallWarehouse(Interceptor[int, int]):
    input_type = int
    output_type = int

    async def enter(self, ctx: int) -> int:
        return ctx


with Runtime() as runtime:
    runtime.run_sync(chain("stock").use(CallWarehouse).build(), 1)
```

```text
ExecutionError: run_sync cannot run chain 'stock': CallWarehouse.enter is async. From sync code use run_blocking(...); from async code use run_async(...)
```
