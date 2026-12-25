# Glossary

## Chain

A list of steps with a name. A chain is a value that describes a workflow. It doesn't do anything until
a [runtime](#runtime) runs it.

See the [Chains guide](../topics/chains.md) for more.

## Cleanup

The last [stage](#stage) of a step, and the only one that always runs. It's the `finally` of an
interceptor.

See [Cleaning up](../topics/interceptors.md#cleaning-up) for more.

## Compile

To check a workflow without running it. This finds steps that don't fit together, and dependencies that
nobody provides.

See [Compiling](../topics/runtime.md#compiling) for more.

## Context

The value that flows through a chain. Your methods receive it as `ctx`. It can be of any type, and we
recommend a dataclass. Not to be confused with a *context variable*, which is a feature of Python.

## Dependency

Something that a step needs to do its work, like a logger or a client. The step declares it as an
annotation, and a chain provides the value.

See the [Dependencies guide](../topics/dependencies.md) for more.

## Interceptor

A step of a workflow, and the class that describes it. It's called that because it can step in between:
on the way in with `enter`, and on the way out with `leave` or `error`.

See the [Interceptors guide](../topics/interceptors.md) for more.

## Isolated

An `AsyncPolicy` is isolated when it has an event loop of its own, on a thread of its own.

## Item

One of the many values that a [stream](#stream) emits.

## Mapped chain

The chain that a [stream](#stream) runs for each of its items.

## Observer

A function that we call after every [stage](#stage), to tell you what happened.

See the [Observability guide](../topics/observability.md) for more.

## Payload

The [context](#context) at the very start: the value that you pass to `run_sync`, `run_async` or
`run_blocking`.

## Plan

A chain that has been [compiled](#compile), and is ready to run.

## Policy

Says where a chain runs: on one thread, on a pool of threads, or on an event loop.

See the [Policies guide](../topics/policies.md) for more.

## Runtime

The object that checks and runs your chains, and that owns the threads and event loops they run on.

See the [Runtime guide](../topics/runtime.md) for more.

## Stage

One method of one step, while it runs: `enter`, `leave`, `error`, `cleanup`, `stream` or `collect`.
Policies place stages, and observers hear about them.

## Step

Anything that you add to a chain with `.use(...)`. Most of the time that's an
[interceptor](#interceptor). It can also be another chain, or a stream chain.

## Stream

A step that turns one value into many items, runs a chain for each of them, and brings the results back
together.

See the [Streams guide](../topics/streams.md) for more.

## Unwinding

What a workflow does on the way out. It visits the steps in reverse order, with `leave` after a success,
and with `error` after a failure.

## Worker

One of the threads of a `ThreadPoolPolicy`, or the only thread of a `ThreadPolicy`.
