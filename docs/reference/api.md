# API Reference

Everything here can be imported from `py_interceptors`. What isn't on this page is ours, and may change
without notice.

The docstrings say the same and a little more, so `help(Runtime)` works, and so does hovering over a
name in your editor.

## Steps

| Name | What it is |
| --- | --- |
| `Interceptor` | The base class of a step: `enter`, `leave`, `error` and `cleanup`. See [Interceptors](../topics/interceptors.md) |
| `StreamInterceptor` | The base class of a step with many items: `stream`, `collect`, `error` and `cleanup`. See [Streams](../topics/streams.md) |

### Attributes of a step

| Attribute | On | What it is |
| --- | --- | --- |
| `input_type` | Both, required | What the step accepts |
| `output_type` | Both, required | What the step returns |
| `emit_type` | `StreamInterceptor`, required | What `stream` gives to the mapped chain, for each item |
| `collect_type` | `StreamInterceptor`, required | What the mapped chain returns, for each item |
| `name` | Both, optional | What to call the step in events and notes, instead of its class name |

## Chains

| Name | What it is |
| --- | --- |
| `chain` | Starts a chain, and works out its types as you add steps. See [Chains](../topics/chains.md) |
| `stream_chain` | Starts a stream chain. See [Streams](../topics/streams.md#building-the-stage) |
| `Chain` | What `chain(...)` builds, and [the type to use](../topics/chains.md#writing-the-types-yourself) in your annotations |
| `StreamChain` | What `stream_chain(...)` builds |

### `Chain`

| Method | What it does |
| --- | --- |
| `.use(step, **dependencies)` | Adds an interceptor class, a chain or a stream chain. Only an interceptor class takes dependencies |
| `.on(policy)` | Chooses where the chain runs |
| `.provide(**dependencies)` | Offers values to everything in the chain |
| `.build()` | Returns the chain as it is |

### `StreamChain`

| Method | What it does |
| --- | --- |
| `.stream(cls)` | Sets the `StreamInterceptor`. You can only do this once |
| `.map(step)` | Sets the interceptor class or chain that runs for each item |
| `.on(policy)` | Chooses where the stage runs |
| `.build()` | Returns the stream chain as it is |

## Running

| Name | What it is |
| --- | --- |
| `Runtime` | Checks and runs chains, and owns the threads. See [Runtime](../topics/runtime.md) |
| `CompiledPlan` | A chain that has been checked. This is what `Runtime.compile` returns |

### `Runtime`

| Method | What it does |
| --- | --- |
| `Runtime(check_types=False)` | With `check_types=True`, checks [every value](../topics/runtime.md#checking-types-at-runtime) against your declared types |
| `.run_sync(chain, payload)` | Runs a workflow that has no async steps |
| `await .run_async(chain, payload)` | Runs any workflow from async code |
| `.run_blocking(chain, payload)` | Runs any workflow from sync code |
| `.compile(chain, *, initial=None)` | Checks a workflow without running it. `initial` is the type of the payload |
| `.add_observer(observer)` | Calls `observer` after every stage, and returns the runtime |
| `.shutdown(wait=True)` | Stops the threads and event loops. Leaving a `with` block does this for you |
| `await .shutdown_async(wait=True)` | The same, from async code. Leaving an `async with` block does this for you |
| `.get_executor(policy)` | The executor behind a `ThreadPolicy` or a `ThreadPoolPolicy`, for when you need to put something on that thread yourself |

### `CompiledPlan`

| Member | What it is |
| --- | --- |
| `.run_sync(payload)` | Runs the plan, if it has no async steps |
| `await .run_async(payload)` | Runs the plan from async code |
| `.input_spec`, `.output_spec` | The types that go in and come out |
| `.is_async` | Whether the plan needs an event loop |

Both `run_*` methods raise an `ExecutionError` if the payload isn't of the type that the plan expects.

## Policies

See the [Policies guide](../topics/policies.md) for how to choose.

| Name | Where it runs |
| --- | --- |
| `ThreadPolicy(name)` | On one thread, called `{name}_0` |
| `ThreadPoolPolicy(name, workers)` | On a pool of up to `workers` threads, called `{name}_0`, `{name}_1` and so on |
| `AsyncPolicy(name=None, isolated=False)` | On the event loop that's running. With `isolated=True`, on an event loop of its own, on a thread called `{name}` |
| `Policy` | The union of these three, for your own annotations |

A name can't be empty, `workers` has to be at least 1, and `isolated=True` needs a name. If not, you get
a `ValueError` when you create the policy.

## Observing

See the [Observability guide](../topics/observability.md).

| Name | What it is |
| --- | --- |
| `ExecutionEvent` | What an observer receives after every stage |
| `Observer` | The type of an observer: a function that takes an `ExecutionEvent` and returns nothing |

## Errors

See [Error Handling](../topics/error-handling.md#the-errors-we-raise) for when you'd get one, and
[Dependencies](../topics/dependencies.md#when-it-doesnt-resolve) for the last four.

| Name | Is a |
| --- | --- |
| `ValidationError` | `Exception` |
| `ExecutionError` | `Exception` |
| `PlacementWarning` | `UserWarning` |
| `DependencyError` | `ValidationError` |
| `UnknownDependencyError` | `DependencyError` |
| `MissingDependencyError` | `DependencyError` |
| `DependencyTypeError` | `DependencyError` |
| `AmbiguousDependencyError` | `DependencyError` |
