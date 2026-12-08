"""In-process ownership of live host routes."""

from dataclasses import dataclass, field
from threading import Lock


@dataclass(frozen=True, eq=False)
class RouteHandle:
    """An immutable identity for one generation of a live host route."""

    kind: str
    target: str
    native: str
    binding: tuple | None = None
    owner: object = field(default=None, repr=False)
    deliver: object = field(default=None, repr=False)


class SurfaceRegistry:
    """Maintain at most one route per kind/target and kind/native."""

    def __init__(self):
        self._lock = Lock()
        self._targets: dict[tuple[str, str], RouteHandle] = {}
        self._natives: dict[tuple[str, str], RouteHandle] = {}

    def open(self, kind, target, native, *, binding=None, owner=None, deliver=None, expected=None):
        with self._lock:
            target_key = (kind, target)
            native_key = (kind, native)
            current = self._targets.get(target_key)
            if expected is not None and current is not expected:
                return None
            if (current is not None and current.native == native
                    and current.binding == binding and current.owner is owner):
                return current

            if current is not None:
                self._remove(current)
            previous = self._natives.get(native_key)
            if previous is not None:
                self._remove(previous)

            handle = RouteHandle(kind, target, native, binding, owner, deliver)
            self._targets[target_key] = handle
            self._natives[native_key] = handle
            return handle

    def _remove(self, handle):
        del self._targets[(handle.kind, handle.target)]
        del self._natives[(handle.kind, handle.native)]

    def resolve(self, expected):
        if expected is None:
            return None
        with self._lock:
            current = self._targets.get((expected.kind, expected.target))
            return current if current is expected else None

    def retire(self, expected):
        with self._lock:
            if self._targets.get((expected.kind, expected.target)) is not expected:
                return False
            self._remove(expected)
            return True

    def for_native(self, kind, native):
        with self._lock:
            return self._natives.get((kind, native))

    def for_target(self, kind, target):
        with self._lock:
            return self._targets.get((kind, target))

    def handles(self, kind):
        with self._lock:
            return tuple(handle for (route_kind, _), handle in self._targets.items()
                         if route_kind == kind)
