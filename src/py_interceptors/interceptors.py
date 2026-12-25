from __future__ import annotations

from collections.abc import Iterable
from typing import ClassVar

from py_interceptors.types import MaybeAsyncIterable, MaybeAwaitable, TypeSpec


class Interceptor[TIn, TOut]:
    """
    One step of a workflow. It takes one value, and returns one value.

    Say what the step accepts and returns with ``input_type`` and ``output_type``,
    and do the work in ``enter``. An interceptor can also wrap the steps that come
    after it, with ``leave``, ``error`` and ``cleanup``. All four methods are
    optional, and any of them may be ``async def``.

    We create a new instance for every run, so ``self`` is a safe place to keep
    something from one method to the next. An annotation without a value is a
    dependency, which we set before ``enter`` is called.

    Example:
        >>> from py_interceptors import Interceptor
        >>>
        >>> class ParseInt(Interceptor[str, int]):
        ...     input_type = str
        ...     output_type = int
        ...
        ...     def enter(self, ctx: str) -> int:
        ...         return int(ctx)
        ...
        >>> ParseInt().enter("42")
        42
    """

    name: ClassVar[str | None] = None
    input_type: ClassVar[TypeSpec] = object
    output_type: ClassVar[TypeSpec] = object

    def enter(self, ctx: TIn) -> MaybeAwaitable[TOut]:
        """Do the work on the way in. If you leave it out, ``ctx`` passes through."""
        return ctx  # type: ignore[return-value]

    def leave(self, ctx: TOut) -> MaybeAwaitable[TOut]:
        """
        Called on the way out, after everything inside this step has succeeded.

        ``ctx`` is the value of the chain at that point. If a later step changed its
        type, it isn't the ``output_type`` of this step.
        """
        return ctx

    def error(self, ctx: TIn | TOut, err: Exception) -> MaybeAwaitable[TOut]:
        """
        Called on the way out, after a step inside this one has failed.

        Return a value to recover, or raise to pass an error on to the next step
        outward. A step doesn't get its own errors.
        """
        try:
            raise err
        finally:
            del err  # or the two would keep each other, and ctx, in memory

    def cleanup(self) -> MaybeAwaitable[None]:
        """
        Give back what this step took. This is its ``finally``.

        Once ``enter`` has been called, this is called exactly once, even if the
        step failed or the run was cancelled.
        """
        return None


class StreamInterceptor[TIn, TEmit, TCollect, TOut]:
    """
    A step that turns one value into many items, and brings the results together.

    ``stream`` takes an ``input_type`` and gives us items of ``emit_type``. We run the
    mapped chain for each of them, which returns a ``collect_type``. Then ``collect``
    turns all of those into one ``output_type``.

    We read ``stream`` to the end before the first item is mapped. If your items are
    large, emit something small like an id, and load the rest in the mapped chain.

    Example:
        >>> from collections.abc import Iterable
        >>> from dataclasses import dataclass
        >>> from py_interceptors import (
        ...     Interceptor,
        ...     Runtime,
        ...     StreamInterceptor,
        ...     chain,
        ...     stream_chain,
        ... )
        >>>
        >>> @dataclass
        ... class Numbers:
        ...     values: list[int]
        ...
        >>> @dataclass
        ... class Number:
        ...     value: int
        ...
        >>> @dataclass
        ... class Squared:
        ...     value: int
        ...
        >>> class Split(StreamInterceptor[Numbers, Number, Squared, int]):
        ...     input_type = Numbers
        ...     emit_type = Number
        ...     collect_type = Squared
        ...     output_type = int
        ...
        ...     def stream(self, ctx: Numbers) -> Iterable[Number]:
        ...         return [Number(value) for value in ctx.values]
        ...
        ...     def collect(self, ctx: Numbers, items: Iterable[Squared]) -> int:
        ...         return sum(item.value for item in items)
        ...
        >>> class Square(Interceptor[Number, Squared]):
        ...     input_type = Number
        ...     output_type = Squared
        ...
        ...     def enter(self, ctx: Number) -> Squared:
        ...         return Squared(ctx.value * ctx.value)
        ...
        >>> stage = stream_chain("split-square").stream(Split).map(Square).build()
        >>> workflow = chain("sum").use(stage).build()
        >>> with Runtime() as runtime:
        ...     result = runtime.run_sync(workflow, Numbers([1, 2, 3]))
        >>> result
        14
    """

    name: ClassVar[str | None] = None
    input_type: ClassVar[TypeSpec] = object
    emit_type: ClassVar[TypeSpec] = object
    collect_type: ClassVar[TypeSpec] = object
    output_type: ClassVar[TypeSpec] = object

    def stream(self, ctx: TIn) -> MaybeAsyncIterable[TEmit]:
        """Return the items, as any iterable. An async generator works too."""
        raise NotImplementedError

    def collect(self, ctx: TIn, items: Iterable[TCollect]) -> MaybeAwaitable[TOut]:
        """Turn the results into one value. They are in the order of the items."""
        raise NotImplementedError

    def error(self, ctx: TIn, err: Exception) -> MaybeAwaitable[TOut]:
        """
        Called when ``stream``, ``collect`` or one of the items has failed.

        Return a value to recover. It becomes the result of the stage.
        """
        try:
            raise err
        finally:
            del err  # or the two would keep each other, and ctx, in memory

    def cleanup(self) -> MaybeAwaitable[None]:
        """
        Give back what this step took. This is its ``finally``.

        Once ``stream`` has been called, this is called exactly once, even if the
        step failed or the run was cancelled.
        """
        return None


type InterceptorCls[TIn, TOut] = type[Interceptor[TIn, TOut]]
type StreamInterceptorCls[TIn, TEmit, TCollect, TOut] = type[
    StreamInterceptor[TIn, TEmit, TCollect, TOut]
]
