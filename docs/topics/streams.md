# Streams

## What are streams for?

Sometimes one value is really many: the rows of a file, or the ids of a batch. A stream turns one value
into items, runs each item through a chain, and brings the results back together as one value.

```mermaid
flowchart LR
    ctx([value]) --> S[stream]
    S --> M1[mapped chain] --> C[collect]
    S --> M2[mapped chain] --> C
    S --> M3[mapped chain] --> C
    C --> result([result])
```

The splitting and the merging live in a `StreamInterceptor`. The work on each item is an ordinary
interceptor or chain, which doesn't know that it's part of something bigger.

## Writing a stream interceptor

```python
from collections.abc import Iterable
from dataclasses import dataclass

from py_interceptors import Interceptor, Runtime, StreamInterceptor, chain, stream_chain


@dataclass
class Batch:
    lines: list[str]


@dataclass
class Report:
    total: int
    error: str | None = None


class SplitLines(StreamInterceptor[Batch, str, int, Report]):
    input_type = Batch  # what the stage receives
    emit_type = str  # what `stream` gives to the mapped chain, for each item
    collect_type = int  # what the mapped chain returns, for each item
    output_type = Report  # what the stage returns

    def stream(self, ctx: Batch) -> Iterable[str]:
        return ctx.lines

    # `items` has the results, in the order that `stream` gave us the items
    def collect(self, ctx: Batch, items: Iterable[int]) -> Report:
        return Report(total=sum(items))

    # Called when `stream`, `collect` or any of the items fails.
    # What we return here becomes the result of the stage.
    def error(self, ctx: Batch, err: Exception) -> Report:
        return Report(total=0, error=str(err))
```

All four types are required, and so are `stream` and `collect`. You can leave out `error`, which then
raises the error again, and `cleanup`, which follows the same rules as
[the one on an interceptor](interceptors.md#cleaning-up). Any of the methods may be `async def`, and
`stream` may be an async generator.

There is no `leave`. By the time that a stream could leave, `collect` has already done the job.

## Building the stage

`stream_chain` ties it together. `.stream(...)` takes your `StreamInterceptor`, and `.map(...)` takes
whatever should happen to each item:

```python
class ParseLine(Interceptor[str, int]):
    input_type = str
    output_type = int

    def enter(self, ctx: str) -> int:
        return int(ctx)


lines = stream_chain("lines").stream(SplitLines).map(ParseLine).build()

# A stream chain is a step, so we put it in a chain to run it
workflow = chain("import").use(lines).build()

with Runtime() as runtime:
    print(runtime.run_sync(workflow, Batch(["1", "2", "4"])))
    # => Report(total=7, error=None)
```

And when one of the lines isn't a number, `SplitLines.error` turns the failure into a report:

```python
with Runtime() as runtime:
    print(runtime.run_sync(workflow, Batch(["1", "x"])))
    # => Report(total=0, error="invalid literal for int() with base 10: 'x'")
```

### Several steps for each item

Map a chain instead of an interceptor:

```python
class StripLine(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.strip()


per_line = chain("line").use(StripLine).use(ParseLine).build()
lines = stream_chain("lines").stream(SplitLines).map(per_line).build()
```

> [!TIP]
> **Give the mapped chain a name**
>
> When you map a bare interceptor, we wrap it in a chain called `stream-map`. That's the name you'll
> find in your [events](observability.md), so a chain of your own is easier to recognize.

## Checked like everything else

`compile` makes sure that the previous step returns what `stream` expects, that the mapped chain
accepts the items, and that `collect` gets what the mapped chain returns:

```python
class Shout(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.upper()


with Runtime() as runtime:
    runtime.compile(
        chain("import").use(stream_chain("lines").stream(SplitLines).map(Shout))
    )
```

```text
ValidationError: StreamChain 'lines' collector expects int but mapped pipeline returns str
```

## How many items at a time?

That depends on the [policy](policies.md) of the mapped chain. It's either its own, or the one that it
inherits:

| Policy | Items at a time |
| --- | --- |
| None, with sync steps | One |
| None, with async steps | All of them |
| `ThreadPolicy` | One, on that thread |
| `ThreadPoolPolicy(workers=n)` | Up to `n` |
| `AsyncPolicy` | All of them |

If the stage is already on a worker of the same pool, that worker takes items as well. So nested streams
on one pool don't wait for each other.

### When an item fails

We don't keep working on something that's going to be thrown away:

- On a pool, when you used `run_sync` or when the whole stage is sync and on that pool, the workers stop
  taking new items. Items that had already started are finished.
- Otherwise, the remaining items are [cancelled](runtime.md#cancellation).

Then the failure goes to the stream interceptor's `error`. For what it looks like when several items
fail, see [Error Handling](error-handling.md#when-many-items-fail).

> [!WARNING]
> **`stream` is read to the end first**
>
> We collect everything from `stream` in a list before the first item is mapped, even if it's a
> generator. If your items are large, see
> [Work through large data](../how-to/work-through-large-data.md).

## Dependencies

A `StreamInterceptor` can declare [dependencies](dependencies.md) like any other step. A stream chain
has no `.provide(...)` of its own, so provide them on a chain around it.
