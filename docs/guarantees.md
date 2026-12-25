# Guarantees

What you can rely on whichever policies you choose, and what you cannot. Each
promise has tests in the file named next to it. The nesting promises are also
tested on randomly generated workflows, which must do the same thing with their
policies as without them.

## Before anything runs

| `compile` guarantees | Tests |
| --- | --- |
| Each step's `input_type` accepts what the previous step declares it returns | `test_types.py` |
| Every declared dependency of every interceptor and stream interceptor resolves, to a value of the right type | `test_dependencies.py` |
| Required metadata and methods are present | `test_validation.py` |
| One policy name means one policy within a workflow | `test_policies.py` |

`run_sync`, `run_async` and `run_blocking` compile first, so nothing has run when
one of these fails.

These compare declarations. Generics are compared by their origin, so
`list[int]` connects to `list[str]`, and `object` or `Any` connects to
everything. To check the values themselves, use
[`Runtime(check_types=True)`](runtime-and-policies.md#checking-types-at-runtime).

## While it runs

| Guarantee | Tests |
| --- | --- |
| `enter` runs in chain order, `leave` and `error` in reverse | `test_chain.py` |
| Once `enter` or `stream` has been called, `cleanup` is called exactly once, as that step's last stage, after success, failure or cancellation | `test_cleanup.py` |
| A run ends only after every stage it started has ended | `test_cleanup.py` |
| The first failure is the one you get: a failing `cleanup` neither replaces it nor swallows a cancellation | `test_cleanup.py` |
| An exception from a fan-out item keeps its `__cause__` | `test_stream.py` |
| A stage under a `ThreadPolicy` runs on that policy's thread and no other | `test_policy_matrix.py`, `test_nesting.py` |
| Nested policies do not deadlock on each other's workers, in any combination, depth or order | `test_nesting.py` |
| A sync chain that a stage runs on its own lane or pool uses the worker the stage already has | `test_nesting.py` |
| A context variable set in `enter` reaches the steps inside it and the step's own later stages | `test_cleanup.py` |
| The runtime keeps no payload after a run, whether it succeeded, failed or was cancelled | `test_memory.py` |
| When a step returns something else than it received, what it received is let go before the next step runs, unless it is also the input of a chain or stream stage that is still running | `test_memory.py` |
| `collect` receives results in the order `stream` emitted the items | `test_stream.py` |
| Every stage that starts produces one event, `cleanup` only where a class defines it | `test_observers.py`, `test_cleanup.py` |

## Not guaranteed

| Not promised | What to do |
| --- | --- |
| Loop-bound objects shared between async stages under a thread policy | Heed the `PlacementWarning`: put the step on an [`AsyncPolicy`](runtime-and-policies.md#async-steps-under-a-thread-policy) |
| Blocking a stage on a run that needs another worker of the lane or pool the stage is on | Nest the chain with [`.use(...)`](runtime-and-policies.md#nesting-policies) |
| Holding a lock or connection from `enter` to a later stage, across a child on another policy, while other runs block on it | Keep the step and its children on one policy, or take it in an [async stage](runtime-and-policies.md#holding-something-scarce-across-a-child) |
| Interrupting a sync stage that is blocking a thread | Give the blocking call its own timeout |
| A lane as a lock around a chain that has children on other policies | Keep the whole chain on the lane, or use a lock |
| Which failure you get when several fan-out items fail at once | Handle `ExceptionGroup` in the stream interceptor's `error`, or return errors as values |
| Results of an observer that raises | [Catch exceptions inside the observer](observability.md#observer-exceptions) |
| Cleanup after `shutdown(wait=False)`, after the process is killed, or when an event loop is closed without cancelling its tasks | Shut down with `wait=True`; run loops with `asyncio.run` |
