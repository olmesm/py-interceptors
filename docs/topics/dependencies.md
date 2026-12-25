# Dependencies

## What are dependencies for?

Sooner or later a step needs something: a logger, a database, a client for somebody else's API. If the
step creates that itself, you can't test it without the real thing. If it imports a global, every test
shares it.

Instead, a step says what it needs, and the chain provides it.

```python
from dataclasses import dataclass, field

from py_interceptors import Chain, Interceptor, Runtime, chain


@dataclass
class Logger:
    name: str
    lines: list[str] = field(default_factory=list)

    def log(self, line: str) -> None:
        self.lines.append(line)
        print(f"[{self.name}] {line}")


class AuditLog(Interceptor[str, str]):
    input_type = str
    output_type = str

    # An annotation without a value is a dependency.
    # It's set before `enter` is called.
    logger: Logger

    def enter(self, ctx: str) -> str:
        self.logger.log(f"user={ctx}")
        return ctx
```

## Providing them

### To one step

Pass the value along when you add the step:

```python
workflow = chain("api").use(AuditLog, logger=Logger("audit")).build()

with Runtime() as runtime:
    runtime.run_sync(workflow, "ada")
    # => [audit] user=ada
```

These are checked on the spot, so a typo doesn't get far:

```python
chain("api").use(AuditLog, loger=Logger("audit"))
```

```text
UnknownDependencyError: AuditLog has no dependency 'loger'. Declared dependencies: logger
```

### To a whole chain

When several steps need the same thing, `.provide(...)` offers it to everything in the chain, including
the chains inside it:

```python
class Greet(Interceptor[str, str]):
    input_type = str
    output_type = str

    logger: Logger

    def enter(self, ctx: str) -> str:
        self.logger.log("greeting")
        return f"Hello, {ctx}"


workflow = chain("api").provide(logger=Logger("api")).use(AuditLog).use(Greet).build()

with Runtime() as runtime:
    print(runtime.run_sync(workflow, "ada"))
    # => [api] user=ada
    # => [api] greeting
    # => Hello, ada
```

You can call `.provide(...)` more than once. If you use a name twice, the later value wins.

## What counts as a dependency?

An attribute of your class is a dependency when:

- it has a type annotation, on the class or on one of its base classes
- its name doesn't start with an underscore
- it isn't a `ClassVar`
- it isn't one of ours: `name`, `input_type`, `output_type`, `emit_type` or `collect_type`

### Optional dependencies

Give the attribute a value, and it becomes optional. You can still replace it with `.use(...)` or
`.provide(...)`:

```python
class QuietAuditLog(Interceptor[str, str]):
    input_type = str
    output_type = str

    # We use this one, unless you provide another
    logger: Logger = Logger("fallback")

    def enter(self, ctx: str) -> str:
        self.logger.log(f"user={ctx}")
        return ctx
```

> [!NOTE]
> **`Logger | None` is not optional**
>
> It only means that `None` is one of the values we accept. To make it optional, write
> `logger: Logger | None = None`.

## How we find the value

For every dependency we look in these places, and stop at the first one that has it:

1. **The step itself**: what you passed to `.use(Cls, ...)`.
2. **The nearest `.provide(...)`**, starting with the innermost chain and working outward. In each
   chain, we look for:
   1. a value with the **same name**
   2. otherwise, the only value of a **matching type**
3. **The default** on the class.

We finish with one chain before we look at the next one out. So what an inner chain provides always
wins over what an outer chain provides, even if only the type matches.

### Two of the same type

If a chain provides two loggers and the names don't match, we can't know which one you mean, and we
won't guess:

```python
workflow = (
    chain("api")
    .provide(audit=Logger("audit"), debug=Logger("debug"))
    .use(AuditLog)
    .build()
)

with Runtime() as runtime:
    runtime.compile(workflow)
```

```text
AmbiguousDependencyError: AuditLog.logger (Logger) matches multiple values in a single provide(...) scope: audit, debug. Provide the one you want as logger=...
```

Provide each value under the name of the attribute that needs it, or pass it to the step directly:

```python
workflow = (
    chain("api")
    .provide(debug=Logger("debug"))
    .use(AuditLog, logger=Logger("audit"))
    .build()
)
```

### What matches?

- **Classes** match by `isinstance`. That means `Mock(spec=Logger)` is a `Logger`.
- **Protocols** match when the value has all of the members. They don't need to be `runtime_checkable`.
- **Unions** match when one of their members does.
- **Generics** match by their origin only. `items: list[int]` accepts any `list`.
- **`Any` and `object`** match everything.

If we can't evaluate an annotation, for example because its type is only imported under
`if TYPE_CHECKING:`, we match it by name and don't check the type.

## When it doesn't resolve

You'll hear about it from `compile` or `.use(...)`, and not from your first request. All of these are a
`DependencyError`, which is a `ValidationError`.

| Error | What happened |
| --- | --- |
| `UnknownDependencyError` | You passed `.use(Cls, foo=...)`, but `Cls` has no dependency called `foo` |
| `MissingDependencyError` | Nobody provides it, and there is no default |
| `DependencyTypeError` | There is a value with the right name, but the wrong type |
| `AmbiguousDependencyError` | One chain provides several values of the right type, and none with the right name |

## Leave it to the caller

If a chain is meant to be reused, let whoever uses it provide the values:

```python
# This one can be used with any logger, including a fake one in your tests
def audited() -> Chain[str, str]:
    return chain("audited").use(AuditLog).use(Greet).build()


# This one has made up its mind. Since the inner chain wins, nobody can change it from outside
def always_production() -> Chain[str, str]:
    return chain("audited").provide(logger=Logger("prod")).use(AuditLog).build()
```

For how to use that in a test, see the [Testing guide](testing.md#swapping-dependencies).
