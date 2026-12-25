# Observability

## What are observers for?

An observer is a function that we call after every stage. It tells you what ran, where it ran, and how
long it took. We don't do any logging of our own, so what you do with that is up to you.

```python
import logging

from py_interceptors import ExecutionEvent, Interceptor, Runtime, chain

logger = logging.getLogger("workflows")


def log_event(event: ExecutionEvent) -> None:
    logger.info(
        "%s.%s took %.1f ms on %s",
        event.step,
        event.stage,
        event.elapsed_ms,
        event.thread,
        extra={"execution_id": event.execution_id, "chain": event.chain},
    )


runtime = Runtime().add_observer(log_event)
```

You can add as many as you like. They are called in the order that you added them.

> [!WARNING]
> **Observers should be quick**
>
> They run on the same thread as the stage, before the next stage starts. If there is real work to do,
> like sending something over the network, hand it over to another thread or a queue.

## What's in an event?

| Field | What it is |
| --- | --- |
| `execution_id` | A number for the run, starting from 1 for each `Runtime`. All stages of one run share it, on whichever thread they are |
| `chain` | The name of the chain that the step is in |
| `path` | The names of all chains from the root down to that one, like `('orders', 'enrich')` |
| `step` | The `name` of the interceptor, or its class name |
| `stage` | `'enter'`, `'leave'`, `'error'`, `'cleanup'`, `'stream'` or `'collect'` |
| `policy` | The policy in effect, like `"ThreadPoolPolicy('api', workers=8)"`, or `None` |
| `thread` | The name of the thread that it ran on |
| `elapsed_ms` | How long the stage took, in milliseconds |
| `error` | What the stage raised, or `None`. For a cancelled stage that's an `asyncio.CancelledError`, which is a `BaseException` and not an `Exception` |

You get an event for every `enter`, `leave`, `error`, `stream` and `collect`, even if your class doesn't
define that method. `cleanup` is only reported if it does.

> [!NOTE]
> **There is no payload in there**
>
> That's on purpose. Your values may be large, or private, and neither belongs in a log by accident.

## Example: finding the slow step

```python
import time
from collections import defaultdict


class Quick(Interceptor[int, int]):
    input_type = int
    output_type = int


class Slow(Interceptor[int, int]):
    input_type = int
    output_type = int

    def enter(self, ctx: int) -> int:
        time.sleep(0.1)
        return ctx


totals: defaultdict[str, float] = defaultdict(float)


def add_up(event: ExecutionEvent) -> None:
    totals[event.step] += event.elapsed_ms


with Runtime().add_observer(add_up) as runtime:
    runtime.run_sync(chain("work").use(Quick).use(Slow).build(), 1)

print(max(totals, key=lambda step: totals[step]))
# => Slow
```

## When an observer raises

An observer runs as a part of the stage. If it raises, that changes what your workflow does:

- **After a stage that succeeded**, the stage now counts as failed, with the exception of the observer.
  If that was an `enter`, the step's own `leave` and `error` won't run. The `error` methods further out
  will.
- **After a stage that failed**, the observer's exception takes the place of the original one, which
  you'll find in its `__context__`.
- **After a stage that was cancelled**, it's still cancelled. The exception is added as a note.

In all three cases, observers that come after it don't get the event. So unless you *want* an observer
to be able to stop a workflow, catch what it might raise.

## Notes on exceptions

You don't need an observer to find out where an exception came from. We add a note to it for every stage
that it passes through. See [Error Handling](error-handling.md#finding-out-where-it-happened).
