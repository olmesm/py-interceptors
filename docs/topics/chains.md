# Chains

A chain is a list of steps with a name. It's also just a value: building one runs nothing, and starts
nothing. That's what allows us to look at the whole workflow and check it before you use it.

```python
from py_interceptors import Interceptor, Runtime, chain


class Strip(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.strip()


class ParseInt(Interceptor[str, int]):
    input_type = str
    output_type = int

    def enter(self, ctx: str) -> int:
        return int(ctx)


parse = chain("parse").use(Strip).use(ParseInt).build()

with Runtime() as runtime:
    print(runtime.run_sync(parse, " 42 "))
    # => 42
```

## What you can add to a chain

`.use(...)` accepts three things:

- an **interceptor class**, with values for its [dependencies](dependencies.md) if you like
- another **chain**
- a **stream chain**, see the [Streams guide](streams.md)

And there are two ways to say something about the whole chain:

- `.on(policy)` chooses where its steps run. See the [Policies guide](policies.md)
- `.provide(...)` offers values to everything inside it. See the [Dependencies guide](dependencies.md)

## Nesting chains

A chain can be a step of another chain. Its interceptors enter and leave at that position, and its own
`.on(...)` and `.provide(...)` apply to it and to whatever is inside it, but not to its parent.

```python
class Double(Interceptor[int, int]):
    input_type = int
    output_type = int

    def enter(self, ctx: int) -> int:
        return ctx * 2


workflow = chain("parse and double").use(parse).use(Double).build()

with Runtime() as runtime:
    print(runtime.run_sync(workflow, " 21 "))
    # => 42
```

This is the main way to reuse something. If two workflows start with the same three steps, make those
three steps a chain.

## Chains don't change

`.use`, `.on` and `.provide` return a new chain, and leave the old one as it was. So you can keep a
base around and build on it, without the variants getting in each other's way:

```python
base = chain("numbers").use(ParseInt)

doubled = base.use(Double)
quadrupled = doubled.use(Double)

with Runtime() as runtime:
    for workflow in (base, doubled, quadrupled):
        print(runtime.run_sync(workflow, "2"))
    # => 2
    # => 4
    # => 8
```

> [!TIP]
> **Build once, run often**
>
> A `Runtime` remembers the chains it has checked, by the identity of the chain object. Build your
> workflows at module level or at startup, and not inside a request handler, so that the check happens
> once.

## Writing the types yourself

`chain(...)` lets your type checker work out the input and output types as you add steps. If you'd like to
write them down as well, `Chain` is the type to use:

```python
from py_interceptors import Chain

workflow: Chain[str, int] = chain("parse").use(ParseInt).build()
```

You can also start from `Chain` itself. An empty chain returns what it's given, so it starts out with the
same type twice:

```python
workflow = Chain[str, str]("parse").use(ParseInt)  # and now it's a `Chain[str, int]`
```

`.build()` returns the chain as it is. It's there so that a builder reads like one, and you can leave
it out.

## Naming

Every chain needs a name. It shows up in errors, in [events](observability.md) and in notes on
exceptions, so pick one that you'd recognize in a log.

```python
chain("")
```

```text
ValueError: Chain requires a non-empty name
```
