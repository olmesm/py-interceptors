"""Which types ``compile`` connects, and what ``check_types=True`` verifies."""

import asyncio
from collections.abc import Iterable, Sequence
from typing import Annotated, Any, Literal, NewType, Protocol, TypedDict

import pytest
from doubles import Fan, Identity, Work, apply_policy

from py_interceptors import (
    Chain,
    ExecutionError,
    Interceptor,
    Policy,
    Runtime,
    ThreadPolicy,
    ThreadPoolPolicy,
    chain,
    stream_chain,
)
from py_interceptors.types import _is_assignable, _matches


class Animal:
    def speak(self) -> str:
        return "..."


class Dog(Animal):
    pass


class Speaker(Protocol):
    def speak(self) -> str: ...


class NamedSpeaker(Speaker, Protocol):
    name: str


class Point(TypedDict):
    x: int


class Point3(TypedDict):
    x: int
    y: int


class Circle(TypedDict):
    radius: int


type Number = int | str
UserId = NewType("UserId", int)
AdminId = NewType("AdminId", UserId)
OrderId = NewType("OrderId", int)


@pytest.mark.parametrize(
    ("provided", "required", "expected"),
    [
        (Dog, Animal, True),
        (Animal, Dog, False),
        (Dog, Any, True),
        (type(None), None, True),
        (int | str, int | str | bytes, True),
        (int | bytes, int | str, False),
        (list[int], Sequence, True),
        (Annotated[int, "meta"], int, True),
        (int, Number, True),
        (bytes, Number, False),
        (Dog, Speaker, True),
        (int, Speaker, False),
        (Dog, NamedSpeaker, True),  # whether an instance has a name shows only later
        (dict, Point, True),
        (Point3, Point, True),
        (Point, Point3, False),
        (Circle, Point, False),
        (int, UserId, True),
        (UserId, int, True),
        (AdminId, UserId, True),
        (OrderId, UserId, False),
        (str, Literal["a", "b"], True),
        (int, Literal["a", "b"], False),
        (Literal["a"], Literal["a", "b"], True),
        (Literal["a", "c"], Literal["a", "b"], False),
        (Literal["a"], str, True),
        (int, float, True),
        (float, int, False),
    ],
)
def test_which_step_outputs_fit_which_inputs(
    provided: object, required: object, expected: bool
) -> None:
    assert _is_assignable(provided, required) is expected


@pytest.mark.parametrize(
    ("value", "spec", "expected"),
    [
        (Dog(), Speaker, True),
        (Dog(), NamedSpeaker, False),
        ({"x": 1}, Point, True),
        ({"radius": 1}, Point, False),
        ("a", Literal["a", "b"], True),
        ("c", Literal["a", "b"], False),
        (True, Literal[1], False),
        (1, UserId, True),
        ("1", UserId, False),
        (1, float, True),
        (None, int | None, True),
        ([1], list[str], True),  # generics are checked by their origin only
    ],
)
def test_which_values_match_a_type(value: object, spec: object, expected: bool) -> None:
    assert _matches(value, spec) is expected


def test_a_typed_dict_flows_through_a_chain() -> None:
    class Move(Interceptor[Point, Point]):
        input_type = Point
        output_type = Point

        def enter(self, ctx: Point) -> Point:
            return {"x": ctx["x"] + 1}

    plan = Runtime().compile(chain("move").use(Move).build())

    assert plan.run_sync({"x": 1}) == {"x": 2}


# --------------------------------------------------------------------------
# What a type checker sees
# --------------------------------------------------------------------------


class NeedsDog(Interceptor[Dog, str]):
    input_type = Dog
    output_type = str

    def enter(self, ctx: Dog) -> str:
        return ctx.speak()


class MakeAnimal(Interceptor[int, Animal]):
    input_type = int
    output_type = Animal

    def enter(self, ctx: int) -> Animal:
        return Animal()


def test_a_type_checker_rejects_what_compile_rejects() -> None:
    """mypy fails on an unused ignore, so each one below asserts an error."""
    dog_chain = chain("dogs").use(NeedsDog).build()
    runtime = Runtime()

    assert runtime.run_sync(dog_chain, Dog()) == "..."
    with pytest.raises(Exception, match="expects Dog but received int"):
        runtime.run_sync(dog_chain, 5)  # type: ignore[misc]
    nested = chain("x").use(MakeAnimal).use(dog_chain)  # type: ignore[arg-type]
    with pytest.raises(Exception, match="expects Dog but received Animal"):
        runtime.compile(nested, initial=int)


# --------------------------------------------------------------------------
# Runtime(check_types=True)
# --------------------------------------------------------------------------


class ReturnsText(Interceptor[Work, Work]):
    input_type = Work
    output_type = Work

    def enter(self, ctx: Work) -> Work:
        return "not work"  # type: ignore[return-value]


class LeavesText(Identity):
    def leave(self, ctx: Work) -> Work:
        return "not work"  # type: ignore[return-value]


class RecoversWithText(Identity):
    def error(self, ctx: Work, err: Exception) -> Work:
        return "not work"  # type: ignore[return-value]


class Fails(Identity):
    def enter(self, ctx: Work) -> Work:
        raise ValueError("boom")


class Untyped(Interceptor[Any, Any]):
    input_type = object
    output_type = object

    def enter(self, ctx: Any) -> Any:
        return "not work"


class EmitsText(Fan):
    def stream(self, ctx: Work) -> Iterable[Work]:
        return ["not work"]  # type: ignore[list-item]


class CollectsText(Fan):
    def collect(self, ctx: Work, items: Iterable[Work]) -> Work:
        return "not work"  # type: ignore[return-value]


def _fan(opener: type[Fan]) -> Chain[Work, Work]:
    return chain("w").use(stream_chain("fan").stream(opener).map(Identity)).build()


BROKEN = [
    pytest.param(
        chain("w").use(ReturnsText).build(),
        r"ReturnsText\.enter returned str but declares output_type = Work",
        id="enter",
    ),
    pytest.param(
        chain("w").use(LeavesText).build(),
        r"Chain 'w' must return Work but LeavesText\.leave returned str",
        id="leave",
    ),
    pytest.param(
        chain("w").use(RecoversWithText).use(Fails).build(),
        r"Chain 'w' must return Work but RecoversWithText\.error returned str",
        id="error",
    ),
    pytest.param(
        chain("w").use(Untyped).use(Identity).build(),
        r"Identity\.enter received str but declares input_type = Work",
        id="after-an-untyped-step",
    ),
    pytest.param(
        _fan(EmitsText),
        r"EmitsText\.stream emitted str but declares emit_type = Work",
        id="stream",
    ),
    pytest.param(
        _fan(CollectsText),
        r"CollectsText\.collect returned str but declares output_type = Work",
        id="collect",
    ),
]


@pytest.mark.parametrize(
    "policy",
    [None, ThreadPolicy("lane"), ThreadPoolPolicy("pool", workers=2)],
    ids=["none", "lane", "pool"],
)
@pytest.mark.parametrize(("workflow", "message"), BROKEN)
def test_check_types_names_the_step_that_broke_its_word(
    workflow: Chain[Work, Work], message: str, policy: Policy | None
) -> None:
    placed = apply_policy(workflow, policy)

    with Runtime(check_types=True) as runtime:
        with pytest.raises(ExecutionError, match=message):
            runtime.run_sync(placed, Work(1))
        with pytest.raises(ExecutionError, match=message):
            asyncio.run(runtime.run_async(placed, Work(1)))


def test_types_are_not_checked_by_default() -> None:
    result: object = Runtime().run_sync(chain("w").use(ReturnsText).build(), Work())

    assert result == "not work"
