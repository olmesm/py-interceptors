# Use it with FastAPI

In this guide we'll run a workflow from a FastAPI application, from both `async def` and `def` routes.

## Open the runtime with your application

The runtime owns threads, so it should live exactly as long as your application does. FastAPI's
[lifespan](https://fastapi.tiangolo.com/advanced/events/) is the place for that. It's also a good moment
to compile your workflows: if one of them is broken, the application won't start.

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import FastAPI, HTTPException, Request

from py_interceptors import Interceptor, Runtime, chain


@dataclass
class OrderRequest:
    item: str
    quantity: int


@dataclass
class Receipt:
    total: int


class TranslateErrors(Interceptor[OrderRequest, OrderRequest]):
    input_type = OrderRequest
    output_type = OrderRequest

    def error(self, ctx: OrderRequest, err: Exception) -> OrderRequest:
        if isinstance(err, KeyError):
            raise HTTPException(404, f"we don't sell {ctx.item}") from err
        # Not ours to explain, so it becomes a 500 and shows up in the logs
        raise err


class PriceOrder(Interceptor[OrderRequest, Receipt]):
    input_type = OrderRequest
    output_type = Receipt

    async def enter(self, ctx: OrderRequest) -> Receipt:
        return Receipt({"espresso": 300}[ctx.item] * ctx.quantity)


create_order = chain("create order").use(TranslateErrors).use(PriceOrder).build()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with Runtime() as runtime:
        runtime.compile(create_order, initial=OrderRequest)
        app.state.runtime = runtime
        yield


app = FastAPI(lifespan=lifespan)
```

`TranslateErrors` is the only step that knows about HTTP. That keeps the rest of the workflow useful in a
CLI or a worker.

## Run it from an `async def` route

```python
@app.post("/orders")
async def post_order(request: Request, order: OrderRequest) -> Receipt:
    runtime: Runtime = request.app.state.runtime
    return await runtime.run_async(create_order, order)
```

## Run it from a `def` route

If the route can't be async, use `run_blocking`. It's the same workflow:

```python
@app.post("/orders/blocking")
def post_order_blocking(request: Request, order: OrderRequest) -> Receipt:
    runtime: Runtime = request.app.state.runtime
    return runtime.run_blocking(create_order, order)
```

> [!WARNING]
> **`def` routes share a limited number of threads**
>
> FastAPI runs them on a pool of 40 threads by default, and `run_blocking` holds one of those until the
> workflow is done. When they are all taken, every other `def` route has to wait, including the ones
> that have nothing to do with your workflow. If you can choose, choose `async def`.

## Try it out

```python
from fastapi.testclient import TestClient

with TestClient(app) as client:
    print(client.post("/orders", json={"item": "espresso", "quantity": 2}).json())
    # => {'total': 600}
    print(client.post("/orders/blocking", json={"item": "tea", "quantity": 1}).json())
    # => {'detail': "we don't sell tea"}
```

## Keep blocking work off the event loop

A sync step without a policy runs on the event loop when you use `run_async`. That's fine for a bit of
validation, and not for a database driver that blocks: your whole application would wait for it. Put
those steps in a chain of their own, and give it a pool:

```python
from py_interceptors import ThreadPoolPolicy

database = ThreadPoolPolicy("database", workers=10)


class SaveReceipt(Interceptor[Receipt, Receipt]):
    input_type = Receipt
    output_type = Receipt

    def enter(self, ctx: Receipt) -> Receipt:
        return ctx  # stands in for a blocking INSERT


create_order = (
    chain("create order")
    .use(TranslateErrors)
    .use(PriceOrder)
    .use(chain("save").use(SaveReceipt).on(database).build())
    .build()
)
```

Now at most ten requests at a time are talking to the database. The others wait for their turn without
holding up the event loop.

## The whole thing

[fastapi_pipeline.py](../../examples/fastapi_pipeline.py) is a complete application with authentication,
and a receipt that shows which thread each step ran on.
