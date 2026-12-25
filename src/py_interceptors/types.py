from __future__ import annotations

import types
import typing
from collections.abc import AsyncIterable, Awaitable, Iterable
from typing import Any, NewType, TypeAliasType, TypeVar, get_args, get_origin

type TypeSpec = Any
type MaybeAwaitable[T] = T | Awaitable[T]
type MaybeAsyncIterable[T] = Iterable[T] | AsyncIterable[T]

# PEP 484: an int is acceptable where a float is expected, and so on.
_PROMOTIONS: dict[object, tuple[type, ...]] = {
    float: (int, float),
    complex: (int, float, complex),
}


def _type_name(spec: object) -> str:
    # A subscripted generic also has __name__, but only that of its origin.
    name = None if get_args(spec) else getattr(spec, "__name__", None)
    return name if isinstance(name, str) else repr(spec)


def _unwrap(spec: object) -> object:
    """Strip the wrappers that do not change which values a spec accepts."""

    while True:
        origin = get_origin(spec)
        if spec is None:
            return types.NoneType
        if origin in (typing.Annotated, typing.ClassVar):
            spec = get_args(spec)[0]
        elif isinstance(spec, TypeAliasType):
            spec = spec.__value__
        elif isinstance(origin, TypeAliasType):
            spec = origin.__value__
        elif isinstance(spec, TypeVar):
            spec = spec.__bound__ or Any
        else:
            return spec


def _is_union(spec: object) -> bool:
    return get_origin(spec) in (typing.Union, types.UnionType)


def _is_protocol(spec: object) -> bool:
    return isinstance(spec, type) and bool(getattr(spec, "_is_protocol", False))


def _protocol_methods(protocol: object) -> list[str]:
    members: Iterable[str] = getattr(protocol, "__protocol_attrs__", ())
    return [name for name in members if callable(getattr(protocol, name, None))]


def _is_assignable(provided: object, required: object) -> bool:
    """
    Whether a value of type ``provided`` satisfies the type spec ``required``.

    ``Any``/``object`` match everything, unions match any member, generics
    compare by origin only (``list[int]`` satisfies ``Sequence``), protocols
    compare by method names, and plain classes compare with ``issubclass``.
    """

    provided = _unwrap(provided)
    required = _unwrap(required)
    if required in (Any, object) or provided in (Any, object):
        return True
    if provided == required:
        return True
    if _is_union(provided):
        return all(_is_assignable(arg, required) for arg in get_args(provided))
    if _is_union(required):
        return any(_is_assignable(provided, arg) for arg in get_args(required))
    if isinstance(provided, NewType):
        # Two NewTypes over one class stay distinct, which is their purpose.
        return _is_assignable(provided.__supertype__, required) and not (
            isinstance(required, NewType)
            and not isinstance(provided.__supertype__, NewType)
        )
    if isinstance(required, NewType):
        # type(payload) is the plain class: a NewType leaves no trace on a value.
        return _is_assignable(provided, required.__supertype__)
    if get_origin(provided) is typing.Literal:
        if get_origin(required) is typing.Literal:
            return set(get_args(provided)) <= set(get_args(required))
        return all(_is_assignable(type(arg), required) for arg in get_args(provided))
    if get_origin(required) is typing.Literal:
        return any(_is_assignable(provided, type(arg)) for arg in get_args(required))
    if typing.is_typeddict(required):
        if typing.is_typeddict(provided):
            have, want = (typing.get_type_hints(td) for td in (provided, required))
            return want.items() <= have.items()
        required = dict
    if typing.is_typeddict(provided):
        provided = dict

    provided_cls = get_origin(provided) or provided
    required_cls = get_origin(required) or required
    if not isinstance(provided_cls, type) or not isinstance(required_cls, type):
        return False
    if _is_protocol(required_cls):
        return required_cls in provided_cls.__mro__ or all(
            hasattr(provided_cls, name) for name in _protocol_methods(required_cls)
        )
    return issubclass(provided_cls, _PROMOTIONS.get(required_cls, required_cls))


def _matches(value: object, spec: object) -> bool:
    """
    Whether ``value`` satisfies ``spec``.

    Sharper than ``_is_assignable(type(value), spec)``: it can test literal
    values, ``TypedDict`` keys and protocol attributes, and it follows
    ``isinstance``, so ``Mock(spec=Client)`` counts as a ``Client``.
    """

    spec = _unwrap(spec)
    if spec in (Any, object):
        return True
    if isinstance(spec, NewType):
        return _matches(value, spec.__supertype__)
    if _is_union(spec):
        return any(_matches(value, arg) for arg in get_args(spec))
    if get_origin(spec) is typing.Literal:
        return any(value == a and type(value) is type(a) for a in get_args(spec))
    if typing.is_typeddict(spec):
        keys: Iterable[str] = getattr(spec, "__required_keys__", ())
        return isinstance(value, dict) and all(key in value for key in keys)

    cls = get_origin(spec) or spec
    if not isinstance(cls, type):
        return False
    if _is_protocol(cls):
        members: Iterable[str] = getattr(cls, "__protocol_attrs__", ())
        return all(hasattr(value, name) for name in members)
    return isinstance(value, _PROMOTIONS.get(cls, cls))
