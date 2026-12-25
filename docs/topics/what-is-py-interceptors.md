# What is py-interceptors?

py-interceptors is a small, declarative library for building workflows in Python. You describe each
step once, as an **interceptor**. You put steps together in a **chain**. We take care of the order
they run in, what happens when one of them fails, and which thread or event loop they run on.

It has no dependencies, and it doesn't care what the rest of your application looks like. Use it
behind a web framework, in a worker, or in a script.

## Why py-interceptors?

If you've worked on a Python service for a while, you've almost certainly met one or more of these:

**The problem**:

- **Repeated wrapping** - The same `try`/`except`/`finally` around every handler, each slightly different
- **Tangled placement** - Business code that knows about executors, event loops and semaphores
- **Two of everything** - One version for sync callers, and another for async callers
- **Late surprises** - A missing client or a mismatched type that shows up on the first real request

**Our solution**: describe the workflow as data, and check it before it runs. A step only says what it
accepts, what it returns and what it needs. Because a chain is a description and not a function call,
we can look at the whole of it, tell you what doesn't fit, and run it where you want it to run.

> [!NOTE]
> **Write the step once, place it later**
>
> A step doesn't know which thread it is on. You choose that per chain, with `.on(...)`, and you can
> change your mind without touching the step.

## Interceptors and chains: the core abstractions

An interceptor wraps the steps that come after it. The way in is `enter`, and the way out is `leave`:

```mermaid
flowchart LR
    ctx([value]) --> AE[A.enter] --> BE[B.enter] --> CE[C.enter]
    CE --> CL[C.leave] --> BL[B.leave] --> AL[A.leave] --> result([result])
```

If you've used middleware, that will look familiar. The difference is that the way in and the way out
are separate methods, so there is no `next()` to call or to forget. When a step fails, the steps
before it get `error` instead of `leave`. Whatever happens, they all get `cleanup`.

The idea isn't ours. It comes from the interceptors of [Pedestal](https://pedestal.io), a Clojure web
framework. We added types, streams, and a choice of threads.

## An example: from simple to sophisticated

If you're the "just show me the code" type, here is one workflow that grows over time.

### One step

```python
from py_interceptors import Interceptor, Runtime, chain


class CountWords(Interceptor[str, int]):
    input_type = str
    output_type = int

    def enter(self, ctx: str) -> int:
        return len(ctx.split())


count = chain("count words").use(CountWords).build()

with Runtime() as runtime:
    print(runtime.run_sync(count, "the quick brown fox"))
    # => 4
```

**Why not just write a regular function?** You could, and for this you should. But here is what the
interceptor can do next that a function can't:

- **Checked together** - A chain won't compile if the next step doesn't accept an `int`
- **Wrapped without changes** - Error handling, timing and cleanup can be added around it
- **Placed without changes** - It can move to another thread, or a pool of them
- **Observed without changes** - Every stage can report how long it took, and where it ran

### Many documents

Now we have a whole folder of documents. `CountWords` stays as it is, and a stream goes around it:

```python
from collections.abc import Iterable

from py_interceptors import StreamInterceptor, stream_chain


class EachDocument(StreamInterceptor[list[str], str, int, int]):
    input_type = list[str]
    emit_type = str
    collect_type = int
    output_type = int

    def stream(self, ctx: list[str]) -> Iterable[str]:
        return ctx

    def collect(self, ctx: list[str], items: Iterable[int]) -> int:
        return sum(items)


documents = stream_chain("documents").stream(EachDocument).map(count).build()
count_all = chain("count all").use(documents).build()

with Runtime() as runtime:
    print(runtime.run_sync(count_all, ["the quick brown fox", "jumps over"]))
    # => 6
```

### Eight at a time

The documents turn out to live on a slow network drive, and we'd like to read eight of them at once:

```python
from py_interceptors import ThreadPoolPolicy

readers = ThreadPoolPolicy("readers", workers=8)
count_all = chain("count all").use(documents.on(readers)).build()

with Runtime() as runtime:
    print(runtime.run_sync(count_all, ["the quick brown fox", "jumps over"]))
    # => 6
```

### See what it does

And now somebody asks which step is the slow one:

```python
from py_interceptors import ExecutionEvent


def report(event: ExecutionEvent) -> None:
    print(f"{event.step}.{event.stage}")


with Runtime().add_observer(report) as runtime:
    runtime.run_sync(chain("one").use(documents).build(), ["the quick brown fox"])
    # => EachDocument.stream
    # => CountWords.enter
    # => CountWords.leave
    # => EachDocument.collect
```

Notice how:

- `CountWords` never changed
- Each addition was a declaration, and not a rewrite
- The business logic is still five lines that you can test on their own

## When you don't need it

We'd rather tell you now than have you find out later:

- **Three function calls in a row** are best written as three function calls.
- **Jobs that must survive a restart** need a job queue. A workflow lives in your process, and ends with it.
- **CPU-heavy pure Python** won't get faster on threads. A pool helps with work that waits, or that
  releases the GIL.

## What next?

- Follow the [Get Started](../tutorials/get-started.md) tutorial
- Read our [Design Principles](design-principles.md)
- See what we [guarantee](guarantees.md), and what we don't
