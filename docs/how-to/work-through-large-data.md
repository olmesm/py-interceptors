# Work through large data

In this guide we'll process a table that's too big to hold in memory.

## The problem

We read everything that `stream` gives us before the first item is mapped. For a list of ids that's
nothing, but if every item is a big row, then the whole table is in memory at once.

## Emit the id, and load the row later

The way around it is to let the items be small, and to load what's big in the mapped chain. A row is then
only in memory while somebody is working on it.

```python
import weakref
from collections.abc import Iterable

from py_interceptors import (
    Interceptor,
    Runtime,
    StreamInterceptor,
    ThreadPoolPolicy,
    chain,
    stream_chain,
)


class Row:
    # Keeps track of the rows in memory, so that we can see that it works
    alive: "weakref.WeakSet[Row]" = weakref.WeakSet()
    most = 0

    def __init__(self, row_id: int) -> None:
        self.total = row_id
        Row.alive.add(self)
        Row.most = max(Row.most, len(Row.alive))


class EachRow(StreamInterceptor[int, int, int, int]):
    input_type = int
    emit_type = int
    collect_type = int
    output_type = int

    # Only the ids, and not the rows
    def stream(self, ctx: int) -> Iterable[int]:
        return range(ctx)

    def collect(self, ctx: int, items: Iterable[int]) -> int:
        return sum(items)


class SumRow(Interceptor[int, int]):
    input_type = int
    output_type = int

    def enter(self, ctx: int) -> int:
        row = Row(ctx)  # stands in for a query
        return row.total


readers = ThreadPoolPolicy("readers", workers=2)
rows = stream_chain("rows").stream(EachRow).map(SumRow).on(readers).build()

with Runtime() as runtime:
    print(runtime.run_sync(chain("sum").use(rows).build(), 1000))
    # => 499500

print("at most two rows in memory:", Row.most <= 2)
# => at most two rows in memory: True
```

The number of rows in memory is the number of `workers`, whatever the size of the table.

## Is one query per row too slow?

Then emit ranges, and load a batch at a time. You choose how much fits in memory:

```python
from itertools import batched


class EachBatch(StreamInterceptor[int, tuple[int, ...], int, int]):
    input_type = int
    emit_type = tuple[int, ...]
    collect_type = int
    output_type = int

    def stream(self, ctx: int) -> Iterable[tuple[int, ...]]:
        return batched(range(ctx), 100)

    def collect(self, ctx: int, items: Iterable[int]) -> int:
        return sum(items)


class SumBatch(Interceptor[tuple[int, ...], int]):
    input_type = tuple[int, ...]
    output_type = int

    def enter(self, ctx: tuple[int, ...]) -> int:
        return sum(row.total for row in map(Row, ctx))


batches = stream_chain("batches").stream(EachBatch).map(SumBatch).on(readers).build()

with Runtime() as runtime:
    print(runtime.run_sync(chain("sum").use(batches).build(), 1000))
    # => 499500
```

## Keep results small too

`collect` gets all of the results at once. If those are big, write them somewhere in the mapped chain, and
return only what you need to know about them, like a file name or a count.

## Large values between steps

You don't have to do anything here. When a step returns something new, we let go of what it was given, so
a table that you've turned into a summary doesn't stay around for the rest of the workflow.

There is one thing to keep in mind: what you pass *into* a nested chain stays in memory until that chain
is done. If that matters, load it inside the nested chain. The details are in our
[Guarantees](../topics/guarantees.md#what-we-keep-in-memory).

> [!NOTE]
> **Moving to another thread doesn't copy anything**
>
> Threads share memory. A chain that goes from the event loop to a pool and back passes a reference
> along, however large the value is.
