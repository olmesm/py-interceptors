"""Which types ``compile`` connects."""

from collections.abc import Sequence
from typing import Annotated, Any, Literal, NewType, Protocol, TypedDict

import pytest

from py_interceptors import (
    Interceptor,
    Runtime,
    chain,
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
