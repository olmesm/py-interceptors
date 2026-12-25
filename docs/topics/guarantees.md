# Guarantees

We'd rather promise a little and keep it. This page lists what you can rely on whichever
[policies](policies.md) you choose, and what you can't. Every promise names the test that holds us to
it, in [`tests/`](../../tests). The ones about nesting are also tested on randomly generated workflows,
which have to do the same thing with their policies as without them.

## Before anything runs

`run_sync`, `run_async` and `run_blocking` all compile first. So if one of these is broken, nothing has
happened yet.

| What `compile` makes sure of | Tests |
| --- | --- |
| Each step's `input_type` accepts what the previous step says it returns | `test_types.py` |
| Every declared dependency can be found, and has the right type | `test_dependencies.py` |
| Nothing is missing: types on every step, `stream` and `collect` on every stream | `test_validation.py` |
| A policy name means one policy within a workflow | `test_policies.py` |

> [!NOTE]
> **We compare what you declare**
>
> Generics are compared by their origin, so `list[int]` connects to `list[str]`. `object` and `Any`
> connect to everything. To check the values themselves, see
> [Checking types at runtime](runtime.md#checking-types-at-runtime).

## While it runs

| What we guarantee | Tests |
| --- | --- |
| `enter` runs in chain order, and `leave` and `error` in reverse | `test_chain.py` |
| Once `enter` or `stream` has been called, `cleanup` is called exactly once, as the last stage of that step, after a success, a failure or a cancellation | `test_cleanup.py` |
| A run only ends after every stage that it started has ended | `test_cleanup.py` |
| You get the first failure. A failing `cleanup` doesn't replace it, and doesn't swallow a cancellation | `test_cleanup.py` |
| An exception from an item in a stream keeps its `__cause__` | `test_stream.py` |
| `collect` gets the results in the order that `stream` gave us the items | `test_stream.py` |
| A stage under a `ThreadPolicy` runs on that thread, and on no other | `test_policy_matrix.py`, `test_nesting.py` |
| Nested policies don't deadlock on each other's workers, in any combination, depth or order | `test_nesting.py` |
| A sync chain that a step runs on its own thread or pool uses the worker that the step already has | `test_nesting.py` |
| A context variable set in `enter` reaches the steps inside it, and the step's own later stages | `test_cleanup.py` |
| Every stage that starts produces one event. For `cleanup`, that's only if your class defines it | `test_observers.py`, `test_cleanup.py` |

## What we keep in memory

| What we guarantee | Tests |
| --- | --- |
| We keep no payload after a run, whether it succeeded, failed or was cancelled | `test_memory.py` |
| When a step returns something new, we let go of what it received before the next step runs | `test_memory.py` |

The second one has an exception: the input of a chain, or of a stream, stays around until that chain or
stream is done.

## Not guaranteed

And this is what you can't rely on, with what to do instead.

| We don't promise | What to do |
| --- | --- |
| That async stages under a thread policy can share a client, a lock or a connection | Listen to the `PlacementWarning`, and [use an `AsyncPolicy`](policies.md#async-steps-under-a-thread-policy) |
| That a step can block on a run that needs another worker of the pool it's on | [Nest the chain](policies.md#calling-the-runtime-from-a-step) with `.use(...)` |
| That a step can hold a lock from `enter` to a later stage while a child runs elsewhere and other runs block on it | [Keep it all on one policy](policies.md#holding-something-scarce-across-a-child), or take the lock in an async step |
| That a sync step can be interrupted while it blocks a thread | Give the blocking call its own timeout |
| That a `ThreadPolicy` works as a lock around a chain with children elsewhere | Keep the whole chain on the thread, or use a lock |
| Which failure you get when several items fail at once | [Handle an `ExceptionGroup`](error-handling.md#when-many-items-fail), or return errors as values |
| That a workflow survives an observer that raises | [Catch exceptions in your observer](observability.md#when-an-observer-raises) |
| Cleanup after `shutdown(wait=False)`, when the process is killed, or when an event loop is closed without cancelling its tasks | Use `with Runtime()`, and run your loops with `asyncio.run` |
