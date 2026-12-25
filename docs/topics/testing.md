# Testing

An interceptor is a plain class, and a chain is a plain value. So most of your tests won't need anything
special from us.

```python
from dataclasses import dataclass, field

from py_interceptors import Chain, ExecutionEvent, Interceptor, Runtime, chain


@dataclass
class Mailer:
    sent: list[str] = field(default_factory=list)

    def send(self, address: str) -> None:
        self.sent.append(address)


class Normalize(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.strip().lower()


class SendWelcome(Interceptor[str, str]):
    input_type = str
    output_type = str

    mailer: Mailer

    def enter(self, ctx: str) -> str:
        self.mailer.send(ctx)
        return ctx


def sign_up() -> Chain[str, str]:
    return chain("sign up").use(Normalize).use(SendWelcome).build()
```

## Testing one step

Create it and call it. There is no runtime involved:

```python
def test_addresses_are_normalized() -> None:
    assert Normalize().enter(" Ada@Example.com ") == "ada@example.com"


test_addresses_are_normalized()
```

## Swapping dependencies

`sign_up` doesn't say which mailer to use. In a test, we put it in a chain that provides a fake one:

```python
def test_new_users_get_a_mail() -> None:
    mailer = Mailer()
    workflow = chain("test").provide(mailer=mailer).use(sign_up()).build()

    with Runtime(check_types=True) as runtime:
        runtime.run_sync(workflow, " Ada@Example.com ")

    assert mailer.sent == ["ada@example.com"]


test_new_users_get_a_mail()
```

A `Mock(spec=Mailer)` works just as well. This only works for a chain that
[leaves the choice to its caller](dependencies.md#leave-it-to-the-caller).

> [!TIP]
> **Turn on `check_types` in tests**
>
> It checks every value against the types that you declared, which finds mistakes that `compile` can't
> see. See [Checking types at runtime](runtime.md#checking-types-at-runtime).

## Testing that a workflow is valid

One short test for each of your workflows will tell you about a missing dependency or a step in the
wrong place:

```python
def test_sign_up_compiles() -> None:
    with Runtime() as runtime:
        runtime.compile(chain("app").provide(mailer=Mailer()).use(sign_up()).build())


test_sign_up_compiles()
```

## Testing what ran

Collect the [events](observability.md) if you care about the order, or about where something ran:

```python
def test_we_normalize_first() -> None:
    events: list[ExecutionEvent] = []
    workflow = chain("test").provide(mailer=Mailer()).use(sign_up()).build()

    with Runtime().add_observer(events.append) as runtime:
        runtime.run_sync(workflow, "ada@example.com")

    entered = [event.step for event in events if event.stage == "enter"]
    assert entered == ["Normalize", "SendWelcome"]


test_we_normalize_first()
```

## Turning warnings into errors

A `PlacementWarning` is easy to miss in the output of a test run. If you use pytest, make it fail the
test instead:

```toml
# pyproject.toml
[tool.pytest.ini_options]
filterwarnings = ["error::py_interceptors.PlacementWarning"]
```
