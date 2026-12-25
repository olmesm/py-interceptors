# Project Structure

In this guide we'll discuss how you could organize a project that has more than a handful of
interceptors.

> [!NOTE]
> **These are recommendations**
>
> Nothing that we show you here is a requirement. We never look for a file or a class by its name or its
> location, so feel free to plot your own course.

## One package per workflow

It's tempting to start with one `interceptors.py`, and it works for a while. We suggest that you group
things by what they do for your users, and not by what kind of class they are:

```text
my_app/
├── workflows/
│   ├── shared/              # Steps that more than one workflow uses
│   │   ├── auth.py
│   │   └── tracing.py
│   │
│   ├── create_order/
│   │   ├── context.py       # The dataclasses that flow through the chain
│   │   ├── steps.py         # The interceptors
│   │   └── workflow.py      # The chain, and nothing else
│   │
│   └── import_products/
│       ├── context.py
│       ├── steps.py
│       ├── streams.py       # Stream interceptors, and the chains they map
│       └── workflow.py
│
├── policies.py              # Every ThreadPolicy, ThreadPoolPolicy and AsyncPolicy
└── domain/                  # Your business rules. Knows nothing about us
```

When a `steps.py` gets long, turn it into a package. Until then, one file is easier to read than five.

### Why put the policies in one file?

Policies are [shared by name](policies.md#names-are-shared). With all of them in one place, you can see
how many threads your application uses, and nobody has to wonder who else is on `database`.

## The workflow file reads like the workflow

If somebody new asks what happens when an order is created, this is the file to show them:

```python no-run
# my_app/workflows/create_order/workflow.py

from py_interceptors import chain

from my_app.policies import database
from my_app.workflows.create_order.steps import (
    ReserveStock,
    SaveOrder,
    TranslateErrors,
    ValidateOrder,
)
from my_app.workflows.shared.auth import Authenticate

create_order = (
    chain("create order")
    .use(TranslateErrors)
    .use(Authenticate)
    .use(ValidateOrder)
    .use(ReserveStock)
    .use(SaveOrder)
    .on(database)
    .build()
)
```

If you find an `if`, a query or an HTTP call in here, it belongs in a step.

## Where do I put X?

### Business rules

Keep them in plain functions and classes, and let an interceptor call them. A rule like "an order over
100 ships for free" shouldn't need a chain to be tested, and it shouldn't have to change when you change
how your workflow is put together.

```python
from dataclasses import dataclass

from py_interceptors import Interceptor


@dataclass
class Order:
    total: int
    shipping: int = 0


# my_app/domain/shipping.py
def shipping_for(total: int) -> int:
    return 0 if total > 100 else 5


# my_app/workflows/create_order/steps.py
class AddShipping(Interceptor[Order, Order]):
    input_type = Order
    output_type = Order

    def enter(self, ctx: Order) -> Order:
        return Order(ctx.total, shipping_for(ctx.total))
```

### Clients, repositories and loggers

Declare them as [dependencies](dependencies.md) of the step, and provide them where your application
starts. Don't put them on the value that flows through the chain: that's for your data, and it's a lot
easier to read in a test when it's nothing else.

### Things that every workflow needs

Authentication, tracing, request ids and translating errors are good candidates for `shared/`. Wait for
the second workflow that needs one before you move it there. `ValidateOrder` will most likely never be
shared, and that's fine.

### The runtime

Make one `Runtime` where your application starts, and hand it to whoever runs a workflow. For a web
application, see [Use it with FastAPI](../how-to/use-with-fastapi.md).
