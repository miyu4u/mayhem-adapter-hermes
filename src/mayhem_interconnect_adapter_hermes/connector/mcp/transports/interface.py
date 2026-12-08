"""Transport-level MCP message exchange and cancellation."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from threading import Lock
from typing import Protocol, TypeVar


class MCPError(RuntimeError):
    def __init__(self, code: str, retry_after: float = 0, *, not_applied: bool = False):
        self.code = code
        self.retry_after = retry_after
        self.not_applied = not_applied
        super().__init__(code)


class SessionExpired(MCPError):
    def __init__(self):
        super().__init__("mcp_session_expired", not_applied=True)


class Cancellation:
    """Cancel one operation, which may make several sequential exchanges."""

    def __init__(self):
        self._lock = Lock()
        self._cancelled = False
        self._interrupt: Callable[[], None] | None = None

    def check(self):
        with self._lock:
            if self._cancelled:
                raise MCPError("poll_interrupted")

    def cancel(self):
        with self._lock:
            self._cancelled = True
            if self._interrupt is not None:
                self._interrupt()

    @contextmanager
    def interrupt_with(self, interrupt: Callable[[], None]) -> Iterator[None]:
        with self._lock:
            if self._cancelled:
                raise MCPError("poll_interrupted")
            self._interrupt = interrupt
        try:
            yield
        finally:
            with self._lock:
                self._interrupt = None


Session = TypeVar("Session")


class MCPTransport(Protocol[Session]):
    def open_session(self) -> Session: ...

    def exchange(
        self, session: Session, message: dict, *, protocol: str | None,
        timeout: float, cancel: Cancellation | None,
    ) -> AbstractContextManager[Iterator[object]]: ...

    def close_session(self, session: Session) -> None: ...
