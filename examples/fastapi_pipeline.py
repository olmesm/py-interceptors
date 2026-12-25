"""
One workflow, behind two FastAPI routes.

In this example, an order is authenticated, priced, and turned into a receipt. We use
the same workflow from both kinds of route:

- ``POST /async/orders`` is an ``async def`` route, and awaits ``run_async``
- ``POST /sync/orders`` is a ``def`` route, and calls ``run_blocking``

The receipt has a trace of the thread that each step ran on, so you can see for
yourself. The two sync steps share one thread. The async step in between runs on the
event loop of the request, or on ours if the route is a ``def``.

A ``def`` route holds one of FastAPI's worker threads until the workflow is done, and
there are 40 of those by default. If you can choose, choose ``async def``.

Run it with ``uv run --with uvicorn uvicorn examples.fastapi_pipeline:app``, or read
``docs/how-to/use-with-fastapi.md`` to build it step by step.
"""

import asyncio
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Request

from py_interceptors import Interceptor, Runtime, ThreadPolicy, chain


@dataclass
class OrderRequest:
    authorization: str | None
    item_id: str
    quantity: int


@dataclass
class AuthorizedOrder:
    user_id: str
    item_id: str
    quantity: int
    trace: list[str]


@dataclass
class PricedOrder:
    user_id: str
    item_id: str
    quantity: int
    unit_price: int
    trace: list[str]


@dataclass
class Receipt:
    order_id: str
    total: int
    trace: list[str]


PRICES = {"sku-1": 5, "sku-2": 12}


def _here(label: str) -> str:
    return f"{label}@{threading.current_thread().name}"


# The only step that knows about HTTP. It comes first, so it wraps everything else.
class ApiBoundary(Interceptor[OrderRequest, OrderRequest]):
    input_type = OrderRequest
    output_type = OrderRequest

    def error(self, ctx: OrderRequest, err: Exception) -> OrderRequest:
        if isinstance(err, PermissionError):
            raise HTTPException(401, "unauthorized") from err
        if isinstance(err, LookupError):
            raise HTTPException(404, str(err)) from err
        # We didn't expect this one. Let it through, so that it ends up in the log.
        raise err


class Authenticate(Interceptor[OrderRequest, AuthorizedOrder]):
    input_type = OrderRequest
    output_type = AuthorizedOrder

    def enter(self, ctx: OrderRequest) -> AuthorizedOrder:
        if ctx.authorization != "Bearer secret-token":
            raise PermissionError("invalid bearer token")
        return AuthorizedOrder(
            "user-123", ctx.item_id, ctx.quantity, [_here("authenticate")]
        )


class LookupPrice(Interceptor[AuthorizedOrder, PricedOrder]):
    input_type = AuthorizedOrder
    output_type = PricedOrder

    async def enter(self, ctx: AuthorizedOrder) -> PricedOrder:
        await asyncio.sleep(0)  # stands in for a call to the pricing service
        if ctx.item_id not in PRICES:
            raise LookupError(f"unknown item {ctx.item_id}")
        trace = [*ctx.trace, _here("lookup-price")]
        return PricedOrder(
            ctx.user_id, ctx.item_id, ctx.quantity, PRICES[ctx.item_id], trace
        )


class IssueReceipt(Interceptor[PricedOrder, Receipt]):
    input_type = PricedOrder
    output_type = Receipt

    def enter(self, ctx: PricedOrder) -> Receipt:
        order_id = f"ord-{ctx.user_id}-{ctx.item_id}"
        total = ctx.quantity * ctx.unit_price
        return Receipt(order_id, total, [*ctx.trace, _here("receipt")])


# Two chains use this, and it's the same thread for both of them
cpu = ThreadPolicy("orders-cpu")

workflow = (
    chain("orders")
    .use(ApiBoundary)
    .use(chain("authenticate").use(Authenticate).on(cpu).build())
    .use(LookupPrice)
    .use(chain("receipt").use(IssueReceipt).on(cpu).build())
    .build()
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with Runtime() as runtime:
        # If there is something wrong with the workflow, we'd like to know before the
        # first request
        runtime.compile(workflow, initial=OrderRequest)
        app.state.runtime = runtime
        yield


app = FastAPI(lifespan=lifespan)


def order_request(
    item_id: Annotated[str, Body()],
    quantity: Annotated[int, Body(gt=0)],
    authorization: Annotated[str | None, Header()] = None,
) -> OrderRequest:
    return OrderRequest(authorization, item_id, quantity)


@app.post("/async/orders", status_code=201)
async def create_order(
    request: Request, order: Annotated[OrderRequest, Depends(order_request)]
) -> Receipt:
    runtime: Runtime = request.app.state.runtime
    return await runtime.run_async(workflow, order)


@app.post("/sync/orders", status_code=201)
def create_order_blocking(
    request: Request, order: Annotated[OrderRequest, Depends(order_request)]
) -> Receipt:
    runtime: Runtime = request.app.state.runtime
    return runtime.run_blocking(workflow, order)
