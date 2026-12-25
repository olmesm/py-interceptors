from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from py_interceptors.chains import Chain
from py_interceptors.errors import ExecutionError
from py_interceptors.types import TypeSpec, _matches, _type_name
from py_interceptors.validation import _async_reason

if TYPE_CHECKING:
    from py_interceptors.runtime import Runtime


@dataclass(frozen=True, slots=True)
class CompiledPlan[TIn, TOut]:
    """
    A chain that has been checked, and is ready to run.

    You get one from ``Runtime.compile(...)``. It knows which types go in and come
    out, and whether it needs an event loop.
    """

    runtime: Runtime
    root: Chain[TIn, TOut]
    input_spec: TypeSpec
    output_spec: TypeSpec
    is_async: bool

    def run_sync(self, payload: TIn) -> TOut:
        """Run this plan on the calling thread. It can't have any async steps."""
        if self.is_async:
            raise ExecutionError(
                f"run_sync cannot run chain {self.root.name!r}: "
                f"{_async_reason(self.root)}. From sync code use run_blocking(...); "
                "from async code use run_async(...)"
            )
        self._validate_payload(payload)
        scope = self.runtime._new_scope(sync_only=True)
        return cast(TOut, self.runtime._run_node_sync(self.root, payload, scope))

    async def run_async(self, payload: TIn) -> TOut:
        """Run this plan from async code."""
        self._validate_payload(payload)
        scope = self.runtime._new_scope(sync_only=False)
        return cast(TOut, await self.runtime._run_node_async(self.root, payload, scope))

    def _validate_payload(self, payload: object) -> None:
        if not _matches(payload, self.input_spec):
            raise ExecutionError(
                f"Plan expects {_type_name(self.input_spec)} but received "
                f"{_type_name(type(payload))}"
            )
