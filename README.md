# py-interceptors

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)

Welcome! Here you will find everything you need to know to get started with and use py-interceptors.

py-interceptors is a small, typed library for building workflows in Python. You describe each step once.
We check that the steps fit together, unwind them when something fails, and run them on the thread, pool
or event loop that you choose.

**Write the step once, place it later.**

```python
from py_interceptors import Interceptor, Runtime, chain


class Normalize(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return ctx.strip().title()


class Greet(Interceptor[str, str]):
    input_type = str
    output_type = str

    def enter(self, ctx: str) -> str:
        return f"Hello, {ctx}"


greeting = chain("greeting").use(Normalize).use(Greet).build()

with Runtime() as runtime:
    print(runtime.run_sync(greeting, " ada "))
    # => Hello, Ada
```

## Dive In

- [What is py-interceptors?](docs/topics/what-is-py-interceptors.md)
- [Get Started](docs/tutorials/get-started.md)

## Installation

You need Python 3.12 or newer. There are no other dependencies.

We aren't on PyPI yet, so install it from GitHub:

```bash
uv add git+https://github.com/olmesm/py-interceptors
# or
pip install git+https://github.com/olmesm/py-interceptors
```

## About the Documentation

The [Get Started](docs/tutorials/get-started.md) **Tutorial** introduces you to the core concepts, like
interceptors, chains and policies. It's a great place to start if you are new here.

---

[**Topics**](#topics) explain one concept at a time. They are **understanding-oriented**, and perfect for
finding out what you can do and why it works the way it does.

---

[**How-to**](#how-to) guides are **goal-oriented** recipes for things that many applications need.

---

[**Reference**](#reference) documentation is **information-oriented**. Go there when you know what you're
looking for.

---

The code in this documentation runs as a part of our tests, so what you read is what you get.

## Topics

### About py-interceptors

- [What is py-interceptors?](docs/topics/what-is-py-interceptors.md)
- [Design Principles](docs/topics/design-principles.md)
- [Guarantees](docs/topics/guarantees.md)

### Building workflows

- [Interceptors](docs/topics/interceptors.md)
- [Chains](docs/topics/chains.md)
- [Streams](docs/topics/streams.md)
- [Dependencies](docs/topics/dependencies.md)
- [Error Handling](docs/topics/error-handling.md)

### Running workflows

- [Runtime](docs/topics/runtime.md)
- [Policies](docs/topics/policies.md)
- [Observability](docs/topics/observability.md)

### Development

- [Project Structure](docs/topics/project-structure.md)
- [Testing](docs/topics/testing.md)

## How-to

- [Use it with FastAPI](docs/how-to/use-with-fastapi.md)
- [Call external APIs](docs/how-to/call-external-apis.md)
- [Work through large data](docs/how-to/work-through-large-data.md)

### Examples

Complete programs that you can run and take apart. Clone the repository, and try
`uv run python -m examples.csv_import_pipeline`.

- [CSV import](examples/csv_import_pipeline.py) | Check every row, and keep the bad ones as values
- [External API fan-out](examples/external_api_fanout.py) | Many async calls, on an event loop of their own
- [Cities to continents](examples/cities_countries_continents.py) | From a thread to the event loop, and back
- [FastAPI](examples/fastapi_pipeline.py) | One workflow behind an `async def` and a `def` route

## Reference

- [API Reference](docs/reference/api.md)
- [Glossary](docs/reference/glossary.md)
- [Changelog](CHANGELOG.md)

## Getting help

Something not working, or not clear? Open an [issue](https://github.com/olmesm/py-interceptors/issues).
Unclear documentation is a bug too.

## License

[MIT](LICENSE)
