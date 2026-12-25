"""
Call an external API for many customers at once.

In this example we turn a list of ids into one call for each of them, and the answers
into a report. All the calls run at the same time, on an event loop of their own.

For a limit on the number of open calls, see ``docs/how-to/call-external-apis.md``.

Run it with ``uv run python -m examples.external_api_fanout``.
"""

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass

from py_interceptors import (
    AsyncPolicy,
    Interceptor,
    Runtime,
    StreamInterceptor,
    chain,
    stream_chain,
)


@dataclass
class CustomerProfile:
    customer_id: int
    name: str
    tier: str


@dataclass
class CustomerReport:
    profiles: list[CustomerProfile]
    premium_count: int


FAKE_API = {
    1: CustomerProfile(1, "Ada", "premium"),
    2: CustomerProfile(2, "Linus", "standard"),
    3: CustomerProfile(3, "Grace", "premium"),
}


class SplitCustomerIds(
    StreamInterceptor[list[int], int, CustomerProfile, CustomerReport]
):
    input_type = list[int]
    emit_type = int
    collect_type = CustomerProfile
    output_type = CustomerReport

    def stream(self, ctx: list[int]) -> Iterable[int]:
        return ctx

    def collect(
        self, ctx: list[int], items: Iterable[CustomerProfile]
    ) -> CustomerReport:
        # We get these in the order of the ids, whichever answer came first.
        # A report by customer number is nicer to read, so we sort them.
        profiles = sorted(items, key=lambda profile: profile.customer_id)
        premium = sum(1 for profile in profiles if profile.tier == "premium")
        return CustomerReport(profiles, premium)


class FetchCustomerProfile(Interceptor[int, CustomerProfile]):
    input_type = int
    output_type = CustomerProfile

    async def enter(self, ctx: int) -> CustomerProfile:
        await asyncio.sleep(0)  # stands in for the HTTP call
        return FAKE_API.get(ctx, CustomerProfile(ctx, "Unknown", "standard"))


# `isolated` gives the calls an event loop on a thread of their own. They won't hold up
# the loop of your application, and they can all share one API client.
customer_api = AsyncPolicy("customer-api", isolated=True)

fetch_customer = (
    chain("fetch customer profile").use(FetchCustomerProfile).on(customer_api).build()
)

fanout_stage = (
    stream_chain("customer fanout").stream(SplitCustomerIds).map(fetch_customer).build()
)

# A stream chain is a step like any other, so we put it in a chain to run it
workflow = chain("customer report").use(fanout_stage).build()


async def run_example() -> CustomerReport:
    async with Runtime() as runtime:
        return await runtime.run_async(workflow, [1, 2, 3])


if __name__ == "__main__":
    print(asyncio.run(run_example()))
