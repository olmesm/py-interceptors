from __future__ import annotations

import inspect
from collections.abc import Iterator, Mapping
from typing import Any, cast

from py_interceptors.chains import (
    BoundInterceptor,
    Chain,
    StreamChain,
    _dependency_hints,
    _has_class_default,
    _interceptor_cls_of,
    _item_input_spec,
    _StepCls,
)
from py_interceptors.errors import (
    AmbiguousDependencyError,
    DependencyTypeError,
    MissingDependencyError,
    ValidationError,
)
from py_interceptors.interceptors import (
    Interceptor,
    StreamInterceptor,
)
from py_interceptors.policies import (
    AsyncPolicy,
    Policy,
    ThreadPolicy,
    ThreadPoolPolicy,
)
from py_interceptors.types import TypeSpec, _is_assignable, _matches, _type_name


def _is_async_callable(fn: object) -> bool:
    return inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)


def _validate_chain(
    chain: Chain[Any, Any],
    initial: TypeSpec | None,
    policies: dict[str, Policy] | None = None,
    provide_stack: tuple[Mapping[str, object], ...] = (),
) -> TypeSpec:
    seen_policies = policies if policies is not None else {}
    _validate_policy(chain.policy, seen_policies)

    chain_scope = dict(chain.provides)
    next_stack = (chain_scope, *provide_stack) if chain_scope else provide_stack

    current: TypeSpec | None = initial
    for idx, item in enumerate(chain.items):
        step_cls = _interceptor_cls_of(item)
        if step_cls is not None:
            _validate_interceptor_cls(step_cls)

        required = _item_input_spec(item)

        if current is None:
            current = required
        elif not _is_assignable(current, required):
            raise ValidationError(
                f"Chain '{chain.name}' item #{idx + 1} expects "
                f"{_type_name(required)} but received {_type_name(current)}"
            )

        if isinstance(item, Chain):
            current = _validate_chain(item, current, seen_policies, next_stack)
        elif isinstance(item, StreamChain):
            current = _validate_stream_chain(item, current, seen_policies, next_stack)
        elif step_cls is not None:
            direct = dict(item.kwargs) if isinstance(item, BoundInterceptor) else {}
            resolve_step_dependencies(step_cls, direct, next_stack)
            current = step_cls.output_type

    return current if current is not None else object


def resolve_step_dependencies(
    interceptor_cls: _StepCls,
    direct: Mapping[str, object],
    provide_stack: tuple[Mapping[str, object], ...],
) -> dict[str, object]:
    """
    Return the attribute map to set on one instance of ``interceptor_cls``.

    Direct bindings win, then the nearest ``provide_stack`` scope (name
    match, else a single type match). A hint with a class default and no
    binding is left to the class; any other unresolved hint raises
    ``MissingDependencyError``.
    """

    resolved = dict(direct)
    missing: list[str] = []
    for name, annotation in _dependency_hints(interceptor_cls).items():
        if name in resolved:
            continue
        value, found = _resolve_from_provide_stack(
            interceptor_cls, name, annotation, provide_stack
        )
        if found:
            resolved[name] = value
        elif not _has_class_default(interceptor_cls, name):
            missing.append(name)
    if missing:
        name = interceptor_cls.__name__
        bind = (
            f"Bind them at .use({name}, ...) or supply"
            if issubclass(interceptor_cls, Interceptor)
            else "Supply"
        )
        raise MissingDependencyError(
            f"{name} is missing required dependencies: {', '.join(sorted(missing))}. "
            f"{bind} them via .provide(...) on this chain or an ancestor."
        )
    return resolved


def _resolve_from_provide_stack(
    interceptor_cls: _StepCls,
    attr_name: str,
    annotation: object,
    provide_stack: tuple[Mapping[str, object], ...],
) -> tuple[object, bool]:
    """
    Walk providers from nearest to root. Prefer a name match (``attr_name``);
    fall back to a single type match at the same scope. A string annotation
    (unresolved forward reference) matches by name only. Raise on type
    mismatch or same-scope ambiguity. Return ``(value, True)`` on success,
    ``(None, False)`` if no provider matched.
    """

    for scope in provide_stack:
        if attr_name in scope:
            value = scope[attr_name]
            if not isinstance(annotation, str) and not _matches(value, annotation):
                raise DependencyTypeError(
                    f"{interceptor_cls.__name__}.{attr_name} expected "
                    f"{_type_name(annotation)}, got "
                    f"{type(value).__name__} from a parent provide(...)"
                )
            return value, True
        if isinstance(annotation, str):
            continue

        candidates = [
            name for name, value in scope.items() if _matches(value, annotation)
        ]
        if len(candidates) == 1:
            return scope[candidates[0]], True
        if len(candidates) > 1:
            raise AmbiguousDependencyError(
                f"{interceptor_cls.__name__}.{attr_name} "
                f"({_type_name(annotation)}) matches multiple values "
                f"in a single provide(...) scope: {', '.join(sorted(candidates))}. "
                f"Provide the one you want as {attr_name}=..."
            )

    return None, False


def _validate_stream_chain(
    stream_chain: StreamChain[Any, Any, Any, Any],
    initial: TypeSpec | None,
    policies: dict[str, Policy],
    provide_stack: tuple[Mapping[str, object], ...] = (),
) -> TypeSpec:
    _validate_policy(stream_chain.policy, policies)

    if stream_chain.opener is None:
        raise ValidationError(
            f"StreamChain '{stream_chain.name}' is missing stream(...)"
        )
    if stream_chain.processor is None:
        raise ValidationError(f"StreamChain '{stream_chain.name}' is missing map(...)")

    opener = stream_chain.opener
    processor = stream_chain.processor
    _validate_stream_interceptor_cls(opener)
    resolve_step_dependencies(opener, {}, provide_stack)

    current = initial if initial is not None else opener.input_type
    if not _is_assignable(current, opener.input_type):
        raise ValidationError(
            f"StreamChain '{stream_chain.name}' expects "
            f"{_type_name(opener.input_type)} but received {_type_name(current)}"
        )

    processor_out = _validate_chain(
        processor, opener.emit_type, policies, provide_stack
    )

    if not _is_assignable(processor_out, opener.collect_type):
        raise ValidationError(
            f"StreamChain '{stream_chain.name}' collector expects "
            f"{_type_name(opener.collect_type)} but mapped pipeline returns "
            f"{_type_name(processor_out)}"
        )

    return opener.output_type


def _validate_interceptor_cls(step_cls: type[Interceptor[Any, Any]]) -> None:
    _validate_step_name(step_cls, "Interceptor")
    missing = [
        attr
        for attr in ("input_type", "output_type")
        if not _has_class_default(step_cls, attr)
    ]
    if missing:
        raise ValidationError(
            f"Interceptor '{step_cls.__name__}' is missing required metadata: "
            + ", ".join(missing)
        )


def _validate_stream_interceptor_cls(
    step_cls: type[StreamInterceptor[Any, Any, Any, Any]],
) -> None:
    _validate_step_name(step_cls, "StreamInterceptor")
    missing_metadata = [
        attr
        for attr in ("input_type", "emit_type", "collect_type", "output_type")
        if not _has_class_default(step_cls, attr)
    ]
    if missing_metadata:
        raise ValidationError(
            f"StreamInterceptor '{step_cls.__name__}' is missing required metadata: "
            + ", ".join(missing_metadata)
        )

    missing_methods = [
        name
        for name in ("stream", "collect")
        if getattr(step_cls, name) is getattr(StreamInterceptor, name)
    ]
    if missing_methods:
        raise ValidationError(
            f"StreamInterceptor '{step_cls.__name__}' is missing required methods: "
            + ", ".join(missing_methods)
        )


def _validate_step_name(step_cls: type[object], type_name: str) -> None:
    name = getattr(step_cls, "name", None)
    if name is None:
        return
    if not isinstance(name, str) or not name:
        raise ValidationError(
            f"{type_name} '{step_cls.__name__}' name must be a non-empty string"
        )


def _validate_policy(policy: Policy | None, policies: dict[str, Policy]) -> None:
    """Every use of one policy name in a workflow must declare the same policy."""

    if policy is None or policy.name is None:
        return
    existing = policies.setdefault(policy.name, policy)
    if existing != policy:
        raise ValidationError(
            f"Policy '{policy.name}' has conflicting declarations: "
            f"{existing!r} and {policy!r}"
        )


def _overrides(step: object, method: str) -> bool:
    """Whether a step, or a step class, defines ``method`` itself."""

    cls = step if isinstance(step, type) else type(step)
    base = StreamInterceptor if issubclass(cls, StreamInterceptor) else Interceptor
    return getattr(cls, method) is not getattr(base, method)


def _async_stages(step_cls: _StepCls) -> list[str]:
    names = (
        ("stream", "collect", "error", "cleanup")
        if issubclass(step_cls, StreamInterceptor)
        else ("enter", "leave", "error", "cleanup")
    )
    return [name for name in names if _is_async_callable(getattr(step_cls, name))]


def _children(
    node: Chain[Any, Any] | StreamChain[Any, Any, Any, Any],
) -> list[object]:
    """The step classes and nested chains directly inside ``node``."""

    if isinstance(node, StreamChain):
        return [part for part in (node.opener, node.processor) if part is not None]
    return [
        item.interceptor_type if isinstance(item, BoundInterceptor) else item
        for item in node.items
    ]


def _async_reason(
    node: Chain[Any, Any] | StreamChain[Any, Any, Any, Any],
) -> str | None:
    """Why ``node`` needs an event loop, or None when it does not."""

    if isinstance(node.policy, AsyncPolicy):
        return f"{node.name!r} is placed on an AsyncPolicy"
    for child in _children(node):
        if isinstance(child, Chain | StreamChain):
            if reason := _async_reason(child):
                return reason
        elif stages := _async_stages(cast(_StepCls, child)):
            return f"{cast(_StepCls, child).__name__}.{stages[0]} is async"
    return None


def _stays_on(
    node: Chain[Any, Any] | StreamChain[Any, Any, Any, Any], policy: Policy
) -> bool:
    """Whether everything in ``node`` is sync and stays under ``policy``."""

    if node.policy not in (None, policy):
        return False
    return all(
        _stays_on(child, policy)
        if isinstance(child, Chain | StreamChain)
        else not _async_stages(cast(_StepCls, child))
        for child in _children(node)
    )


def _placement_warnings(
    node: Chain[Any, Any] | StreamChain[Any, Any, Any, Any],
    inherited: Policy | None,
    path: tuple[str, ...],
) -> Iterator[str]:
    """Placements that run, but break steps that keep loop-bound objects."""

    policy = node.policy or inherited
    path = (*path, node.name)
    for child in _children(node):
        if isinstance(child, Chain | StreamChain):
            yield from _placement_warnings(child, policy, path)
            continue
        step_cls = cast(_StepCls, child)
        stages = _async_stages(step_cls)
        if len(stages) < 2 or not isinstance(policy, ThreadPolicy | ThreadPoolPolicy):
            continue
        yield (
            f"{step_cls.__name__} in {' > '.join(path)} has async "
            f"{' and '.join(stages)} under {type(policy).__name__}({policy.name!r}), "
            "where every async stage gets its own event loop. A client, lock or "
            f"connection opened in {stages[0]} will not work in {stages[-1]}. Put the "
            "step in a child chain with .on(AsyncPolicy()), or with "
            ".on(AsyncPolicy('io', isolated=True)) to keep it off the caller's loop. "
            "If its stages share nothing like that, silence this with "
            "warnings.filterwarnings('ignore', category=PlacementWarning)."
        )
