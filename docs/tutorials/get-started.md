# Get Started

## Goals

In this guide we will:

1. Install py-interceptors
2. Write a few interceptors and run them as a workflow
3. See what happens when the pieces don't fit together
4. Go from one order to a whole queue of them, and choose which threads do the work
5. Find out what might be good to read next

## Requirements

If you want to follow along, you will need the following things:

1. [Python 3.12 or newer](https://www.python.org/downloads/)
2. A project to install into. We use [uv](https://docs.astral.sh/uv/), but `pip` works just as well
3. A file to put the code in, or a `python` session to paste it into

## Steps

For this tutorial, we'll build the checkout of a small coffee shop. An order comes in as text,
like `"espresso x2"`, and leaves with a price on it.

We will make the following interceptors:

- `ParseOrder`, which turns the text into an `Order`
- `PriceOrder`, which works out what the order costs
- `FrontDesk`, which turns our internal errors into something we can tell a customer

### Install

```bash
uv add git+https://github.com/olmesm/py-interceptors
```

### Creating our first interceptor

The basic building blocks of a workflow are interceptors. An interceptor is a class that takes one
value and returns one value.

```python
from dataclasses import dataclass

from py_interceptors import Interceptor


@dataclass
class Order:
    item: str
    quantity: int


class ParseOrder(Interceptor[str, Order]):
    # What this step accepts, and what it returns.
    # We use these to check that your steps fit together.
    input_type = str
    output_type = Order

    # `enter` does the work. `ctx` is the value coming in.
    def enter(self, ctx: str) -> Order:
        item, quantity = ctx.split(" x")
        return Order(item, int(quantity))
```

There is nothing special about this class, so you can try it on its own:

```python
print(ParseOrder().enter("espresso x2"))
# => Order(item='espresso', quantity=2)
```

> [!NOTE]
> **Why do I write the types twice?**
>
> `Interceptor[str, Order]` is for your type checker and your editor. `input_type` and `output_type`
> are for us: they are still there when your program runs, so we can check the workflow before it
> handles its first order.

### Try our first workflow out

Interceptors are tied together by a *chain*, and run by a `Runtime`.

```python
from py_interceptors import Runtime, chain

checkout = chain("checkout").use(ParseOrder).build()

with Runtime() as runtime:
    print(runtime.run_sync(checkout, "espresso x2"))
    # => Order(item='espresso', quantity=2)
```

One step isn't much of a workflow yet. Let's add a second.

### Adding a second step

`PriceOrder` needs to know what things cost. We could reach for a global here, but then every test
would share it. Instead, we'll say what the step needs and hand it over later.

```python
@dataclass
class PricedOrder:
    order: Order
    total: int  # in cents


@dataclass
class Menu:
    prices: dict[str, int]


class PriceOrder(Interceptor[Order, PricedOrder]):
    input_type = Order
    output_type = PricedOrder

    # An annotation without a value is a dependency.
    # We set it for you before `enter` is called.
    menu: Menu

    def enter(self, ctx: Order) -> PricedOrder:
        return PricedOrder(ctx, self.menu.prices[ctx.item] * ctx.quantity)
```

Now we add the step to our chain, and provide the menu:

```python
menu = Menu({"espresso": 300, "latte": 450})

checkout = (
    chain("checkout")
    # Every step in this chain can now ask for a `Menu`
    .provide(menu=menu)
    .use(ParseOrder)
    .use(PriceOrder)
    .build()
)

with Runtime() as runtime:
    print(runtime.run_sync(checkout, "espresso x2").total)
    # => 600
```

### What if we get it wrong?

Helpful errors before anything runs are a core concept of py-interceptors. We really want to ensure
that your workflow is valid.

Let's forget to provide the menu:

```python
with Runtime() as runtime:
    runtime.compile(chain("checkout").use(ParseOrder).use(PriceOrder).build())
```

```text
MissingDependencyError: PriceOrder is missing required dependencies: menu. Bind them at .use(PriceOrder, ...) or supply them via .provide(...) on this chain or an ancestor.
```

And let's put the steps in the wrong order. Your type checker will already complain about this one,
but let's say you didn't run it:

```python
with Runtime() as runtime:
    runtime.compile(
        chain("checkout").provide(menu=menu).use(PriceOrder).use(ParseOrder).build()
    )
```

```text
ValidationError: Chain 'checkout' item #2 expects str but received PricedOrder
```

Notice that we called `compile` here, and not `run_sync`. The `run_*` methods compile for you, but
doing it yourself when your application starts means that a broken workflow stops the deploy instead
of the first customer.

### Handling errors

What if someone orders something that we don't sell?

```python
with Runtime() as runtime:
    runtime.run_sync(checkout, "tea x1")
```

```text
KeyError: 'tea'
```

That's correct, but not something we want to tell a customer. So far we have only used `enter`. An
interceptor can also have an `error` method, which is called when a step *after* it fails:

```python
class OrderRefused(Exception):
    pass


class FrontDesk(Interceptor[str, str]):
    input_type = str
    output_type = str

    # There is no `enter` here, so the order passes through unchanged.

    def error(self, ctx: str, err: Exception) -> str:
        if isinstance(err, KeyError):
            raise OrderRefused(f"Sorry, we don't sell {err.args[0]}") from err
        # We don't know this one, so we leave it as it is
        raise err


checkout = (
    chain("checkout")
    .provide(menu=menu)
    # First in, last out: `FrontDesk` wraps everything below it
    .use(FrontDesk)
    .use(ParseOrder)
    .use(PriceOrder)
    .build()
)

with Runtime() as runtime:
    runtime.run_sync(checkout, "tea x1")
```

```text
OrderRefused: Sorry, we don't sell tea
```

`ParseOrder` and `PriceOrder` didn't have to change, and neither of them knows that there is a
customer.

> [!TIP]
> **There are two more methods**
>
> `leave` runs on the way back out after a success, and `cleanup` always runs last, whatever happened.
> See the [Interceptors guide](../topics/interceptors.md) for what each of them is good at.

### From one order to many

It's morning, and there is a queue. We'd like to price every order in it and add up the takings.

For that we use a `StreamInterceptor`. It turns one value into many items, and brings the results
back together at the end:

```python
from collections.abc import Iterable

from py_interceptors import StreamInterceptor, stream_chain


class MorningRush(StreamInterceptor[list[str], str, PricedOrder, int]):
    input_type = list[str]  # the whole queue comes in
    emit_type = str  # one order goes out at a time
    collect_type = PricedOrder  # this is what comes back for each of them
    output_type = int  # and this is what we make of it

    def stream(self, ctx: list[str]) -> Iterable[str]:
        return ctx

    def collect(self, ctx: list[str], items: Iterable[PricedOrder]) -> int:
        return sum(item.total for item in items)


# `map` says what happens to each item. We already have a chain for that!
rush = stream_chain("rush").stream(MorningRush).map(checkout).build()
morning = chain("morning").use(rush).build()

with Runtime() as runtime:
    print(runtime.run_sync(morning, ["espresso x2", "latte x1", "espresso x1"]))
    # => 1350
```

### Choosing where the work happens

Right now, one thread handles one order after another. Let's hire some baristas:

```python
from py_interceptors import ThreadPoolPolicy

baristas = ThreadPoolPolicy("baristas", workers=3)

rush = stream_chain("rush").stream(MorningRush).map(checkout).on(baristas).build()
morning = chain("morning").use(rush).build()

with Runtime() as runtime:
    print(runtime.run_sync(morning, ["espresso x2", "latte x1", "espresso x1"]))
    # => 1350
```

The only thing that changed is `.on(baristas)`. The same interceptors now handle three orders at a
time, on threads that the runtime starts for you, and stops again at the end of the `with` block.

## What next?

What you've seen above is enough to be useful, and you could stop here. When you want more:

#### Understand the idea

- [What is py-interceptors?](../topics/what-is-py-interceptors.md) explains the problem we are
  solving, and when you *don't* need us.

#### Get more out of your steps

- [Interceptors](../topics/interceptors.md) covers `leave` and `cleanup`.
- [Dependencies](../topics/dependencies.md) covers everything you can do with `provide`.

#### Put it in a real application

- [Use it with FastAPI](../how-to/use-with-fastapi.md)
- [Call external APIs](../how-to/call-external-apis.md)
- [Project Structure](../topics/project-structure.md) and [Testing](../topics/testing.md)

#### Mix threads and async

- [Policies](../topics/policies.md) shows how to combine them in one workflow.

#### Get help

- Open a [GitHub issue](https://github.com/olmesm/py-interceptors/issues)
