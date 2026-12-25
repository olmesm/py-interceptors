from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ThreadPolicy:
    """
    Runs a chain on one thread, that does one thing at a time.

    Use it for something that has to stay on the same thread, like a SQLite
    connection. All chains in a runtime that use the same name share the thread.
    """

    name: str

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("ThreadPolicy requires a non-empty name")


@dataclass(frozen=True, slots=True)
class ThreadPoolPolicy:
    """
    Runs a chain on a pool of up to ``workers`` threads.

    Use it for work that blocks, like a database driver. All chains in a runtime
    that use the same name share the pool, so ``workers`` is a limit on all of them
    together.
    """

    name: str
    workers: int

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("ThreadPoolPolicy requires a non-empty name")
        if self.workers <= 0:
            raise ValueError("ThreadPoolPolicy.workers must be > 0")


@dataclass(frozen=True, slots=True)
class AsyncPolicy:
    """
    Runs a chain on an event loop.

    By default that's the loop that is already running the workflow: yours with
    ``run_async``, and one of ours with ``run_blocking``. If you give it a name, we
    only use that to check that no other policy has the same one.

    With ``isolated=True``, the chain gets an event loop on a thread of its own. All
    chains in a runtime that use the same name share it, so this needs a name. Use it
    to keep a client on one loop, or to keep slow work away from your application.
    """

    name: str | None = None
    isolated: bool = False

    def __post_init__(self) -> None:
        if self.name is None:
            if self.isolated:
                raise ValueError("AsyncPolicy(isolated=True) requires a name")
        elif not self.name:
            raise ValueError("AsyncPolicy requires a non-empty name")


Policy = ThreadPolicy | ThreadPoolPolicy | AsyncPolicy
