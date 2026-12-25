# Call external APIs

In this guide we'll fetch a number of customers from an API at the same time, share one client between
the calls, and keep the number of open requests under control.

## Fetch one

Let's start with a client. We'll use a fake one here that remembers how busy it was. In your application
this would be something like an `httpx.AsyncClient`.

```python
import asyncio
from collections.abc import Iterable

from py_interceptors import (
    AsyncPolicy,
    Interceptor,
    Runtime,
    StreamInterceptor,
    chain,
    stream_chain,
)


class CustomerApi:
    def __init__(self) -> None:
        self.open = 0
        self.busiest = 0

    async def get(self, customer_id: int) -> str:
        self.open += 1
        self.busiest = max(self.busiest, self.open)
        await asyncio.sleep(0.1)
        self.open -= 1
        return f"customer {customer_id}"


class FetchCustomer(Interceptor[int, str]):
    input_type = int
    output_type = str

    api: CustomerApi

    async def enter(self, ctx: int) -> str:
        return await self.api.get(ctx)
```

## Fetch many

A [stream](../topics/streams.md) turns a list of ids into one call for each of them. On an
`AsyncPolicy`, all of them run at the same time:

```python
class EachCustomer(StreamInterceptor[list[int], int, str, list[str]]):
    input_type = list[int]
    emit_type = int
    collect_type = str
    output_type = list[str]

    def stream(self, ctx: list[int]) -> Iterable[int]:
        return ctx

    def collect(self, ctx: list[int], items: Iterable[str]) -> list[str]:
        return list(items)


# `isolated` gives these calls an event loop on a thread of their own,
# so that a slow moment in your application doesn't hold them up, or the other way around.
customer_api = AsyncPolicy("customer-api", isolated=True)

api = CustomerApi()
fetch = chain("fetch").provide(api=api).use(FetchCustomer).on(customer_api).build()
customers = (
    chain("customers")
    .use(stream_chain("each").stream(EachCustomer).map(fetch).build())
    .build()
)

ids = list(range(20))

with Runtime() as runtime:
    result = runtime.run_blocking(customers, ids)
    print(len(result), "customers,", api.busiest, "at a time")
    # => 20 customers, 20 at a time
```

Twenty requests at once may be fine. Two thousand is probably not what the other side had in mind.

## Set a limit

The limit is something that the step needs, so it's a [dependency](../topics/dependencies.md) like any
other:

```python
class FetchCustomerPolitely(Interceptor[int, str]):
    input_type = int
    output_type = str

    api: CustomerApi
    limit: asyncio.Semaphore

    async def enter(self, ctx: int) -> str:
        async with self.limit:
            return await self.api.get(ctx)


api = CustomerApi()
fetch = (
    chain("fetch")
    .provide(api=api, limit=asyncio.Semaphore(5))
    .use(FetchCustomerPolitely)
    .on(customer_api)
    .build()
)
customers = (
    chain("customers")
    .use(stream_chain("each").stream(EachCustomer).map(fetch).build())
    .build()
)

with Runtime() as runtime:
    result = runtime.run_blocking(customers, ids)
    print(len(result), "customers,", api.busiest, "at a time")
    # => 20 customers, 5 at a time
```

> [!WARNING]
> **Clients and semaphores belong to one event loop**
>
> Once it's been used, a semaphore or a client can't move to another loop. An isolated `AsyncPolicy`
> helps with that, because everything on it runs on the same loop for as long as the runtime is open.
> If you open a second runtime, for example in a test, give it a chain with a semaphore of its own.

## What if one of them fails?

The other requests are cancelled, and the error goes to `EachCustomer.error`. If you'd rather have the
customers that did work, catch the error in the step, and return it as a value:

```python
from dataclasses import dataclass


@dataclass
class Unavailable:
    customer_id: int


class FetchIfPossible(Interceptor[int, str | Unavailable]):
    input_type = int
    output_type = str | Unavailable

    api: CustomerApi

    async def enter(self, ctx: int) -> str | Unavailable:
        try:
            return await self.api.get(ctx)
        except ConnectionError:
            return Unavailable(ctx)
```

## The whole thing

[external_api_fanout.py](../../examples/external_api_fanout.py) is a complete example that you can run.
