from __future__ import annotations

from contextlib import AbstractContextManager, closing
from pathlib import Path
from typing import Any


class LegacySessionAdapter:
    def open(self, home: Path | None, *, read_only: bool) -> AbstractContextManager[Any]:
        from hermes_state import SessionDB

        return closing(SessionDB(None if home is None else home / "state.db", read_only=read_only))

    def agent_kwargs(self, handle: Any) -> dict[str, Any]:
        return {"session_db": handle}

    def create_session(self, handle: Any, session_id: str, source: str, *, cwd: str | None) -> None:
        handle.create_session(session_id, source, cwd=cwd)

    def append_message(self, handle: Any, session_id: str, role: str, *, content: str,
                       tool_name: str, tool_call_id: str) -> int:
        return handle.append_message(session_id, role, content=content, tool_name=tool_name,
                                     tool_call_id=tool_call_id)
