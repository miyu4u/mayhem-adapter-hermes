"""Host-neutral request, result, and registration contracts."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol


@dataclass(frozen=True)
class InkReference:
    route: str | None
    binding: tuple | None = None
    handle: object | None = field(default=None, repr=False)


@dataclass(frozen=True)
class MayhemRequest:
    action: str
    args: Mapping[str, object]
    native_session: str
    call_id: str | None = None
    # Constructed by the host, outside the command/model argument schema.
    reference: object | None = field(default=None, repr=False)

    def __post_init__(self):
        object.__setattr__(self, "args", MappingProxyType(dict(self.args)))


@dataclass(frozen=True)
class MayhemFailure:
    code: str
    outcome_unknown: bool = False
    details: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class MayhemResult:
    payload: object = None
    failure: MayhemFailure | None = None
    reference: object | None = field(default=None, repr=False)

    @classmethod
    def failed(cls, code, *, outcome_unknown=False, details=None):
        return cls(failure=MayhemFailure(code, outcome_unknown, details or {}))


Submit = Callable[[MayhemRequest], MayhemResult]


class SurfaceInterface(Protocol):
    submit: Submit

    def register(self, ctx) -> None: ...
