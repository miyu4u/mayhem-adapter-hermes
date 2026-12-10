from __future__ import annotations

from contextlib import ExitStack
import logging
from pathlib import Path
from typing import Any

from .session_interface import SessionInterface

logger = logging.getLogger(__name__)


class SessionStorage:
    """Open each adapter lazily and own its handle until close."""

    def __init__(
        self,
        legacy: SessionInterface,
        primary: SessionInterface | None,
        *,
        home: Path | None = None,
        read_only: bool = False,
    ) -> None:
        self._adapters = (primary, legacy)
        self._home = home
        self._read_only = read_only
        self._handles: dict[int, Any] = {}
        self._cleanup = ExitStack()
        self._closed = False

    def _call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        if self._closed:
            raise RuntimeError("Session storage is closed")
        primary_error: Exception | None = None
        for index, adapter in enumerate(self._adapters):
            if adapter is None:
                continue
            try:
                if index not in self._handles:
                    self._handles[index] = self._cleanup.enter_context(
                        adapter.open(self._home, read_only=self._read_only)
                    )
                return getattr(adapter, method)(self._handles[index], *args, **kwargs)
            except Exception as exc:
                if index == 1:
                    if primary_error is not None:
                        raise exc from primary_error
                    raise
                primary_error = exc
                logger.debug("Primary session %s failed (%s); trying legacy", method, type(exc).__name__)
        raise RuntimeError("No session adapter configured")

    def agent_kwargs(self) -> dict[str, Any]:
        """Return the native keyword and handle for the installed AIAgent."""
        return self._call("agent_kwargs")

    def create_session(self, session_id: str, source: str, *, cwd: str | None = None) -> None:
        self._call("create_session", session_id, source, cwd=cwd)

    def append_message(self, session_id: str, role: str, *, content: str,
                       tool_name: str, tool_call_id: str) -> int:
        return self._call("append_message", session_id, role, content=content, tool_name=tool_name,
                          tool_call_id=tool_call_id)
    def close(self) -> None:
        self._closed = True
        self._cleanup.close()

    def __enter__(self) -> SessionStorage:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
