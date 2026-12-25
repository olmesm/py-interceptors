"""
Go from a thread to the event loop, and back again.

In this example, the workflow lives on a thread of its own. In the middle it has to
call a service, and that's async. So we place just that part on the event loop, and
the last step carries on where the first one was:

    ThreadPolicy("main") -> AsyncPolicy() -> ThreadPolicy("main")

Run it with ``uv run python -m examples.cities_countries_continents``.
"""

import asyncio
from collections import Counter
from collections.abc import Iterable
from itertools import batched

from py_interceptors import (
    AsyncPolicy,
    Interceptor,
    Runtime,
    StreamInterceptor,
    ThreadPolicy,
    chain,
    stream_chain,
)

COUNTRY_OF = {
    "London": "UK",
    "Paris": "France",
    "Berlin": "Germany",
    "Madrid": "Spain",
    "Tokyo": "Japan",
    "Sydney": "Australia",
}

CONTINENT_OF = {
    "UK": "Europe",
    "France": "Europe",
    "Germany": "Europe",
    "Spain": "Europe",
    "Japan": "Asia",
    "Australia": "Oceania",
}


# The service takes up to three cities at a time, so we send them in chunks
class ChunkCities(StreamInterceptor[list[str], tuple[str, ...], list[str], list[str]]):
    input_type = list[str]
    emit_type = tuple[str, ...]
    collect_type = list[str]
    output_type = list[str]

    def stream(self, ctx: list[str]) -> Iterable[tuple[str, ...]]:
        return batched(ctx, 3)

    def collect(self, ctx: list[str], items: Iterable[list[str]]) -> list[str]:
        return [country for chunk in items for country in chunk]


class FetchCountries(Interceptor[tuple[str, ...], list[str]]):
    input_type = tuple[str, ...]
    output_type = list[str]

    async def enter(self, ctx: tuple[str, ...]) -> list[str]:
        await asyncio.sleep(0.01)  # stands in for the HTTP call
        return [COUNTRY_OF.get(city, "Unknown") for city in ctx]


class GroupByContinent(Interceptor[list[str], Counter[str]]):
    input_type = list[str]
    # We compare generics by their origin, so a plain `Counter` says enough
    output_type = Counter

    def enter(self, ctx: list[str]) -> Counter[str]:
        return Counter(CONTINENT_OF.get(country, "Other") for country in ctx)


# `AsyncPolicy()` is the event loop that's already running: the caller's
enrich_countries = (
    chain("fetch countries").use(FetchCountries).on(AsyncPolicy()).build()
)

chunk_cities = (
    stream_chain("chunk cities").stream(ChunkCities).map(enrich_countries).build()
)

# What doesn't have a policy of its own uses this one. That's `chunk_cities`, and
# `GroupByContinent`.
workflow = (
    chain("cities -> continents")
    .use(chunk_cities)
    .use(GroupByContinent)
    .on(ThreadPolicy("main"))
    .build()
)

EXAMPLE_CITIES = ["London", "Paris", "Berlin", "Madrid", "Tokyo", "Sydney"]


async def run_example() -> Counter[str]:
    async with Runtime() as runtime:
        return await runtime.run_async(workflow, EXAMPLE_CITIES)


if __name__ == "__main__":
    print(asyncio.run(run_example()))
