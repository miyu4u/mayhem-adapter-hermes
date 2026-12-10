from __future__ import annotations

from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any


class SessionAdapter:
    def open(self, home: Path | None, *, read_only: bool) -> AbstractContextManager[Any]:
        from persistence_assembly import open_persistence, open_persistence_reader, profile_scope

        scope = profile_scope(home=home)
        if read_only:
            return open_persistence_reader(scope.profile_dir / "state.db")
        return open_persistence(scope, eager=True)

    def agent_kwargs(self, handle: Any) -> dict[str, Any]:
        return {"persistence": handle}

    def create_session(self, handle: Any, session_id: str, source: str, *, cwd: str | None) -> None:
        from persistence.conversation.sessions import NewSession
        from persistence.core.identity import SessionId

        handle.sessions.create(NewSession(session_id=SessionId(session_id), source=source, cwd=cwd))

    def append_message(self, handle: Any, session_id: str, role: str, *, content: str,
                       tool_name: str, tool_call_id: str) -> int:
        from persistence.conversation.messages import NewMessage
        from persistence.core.identity import SessionId

        message = NewMessage.from_live(dict(role=role, content=content, tool_name=tool_name,
                                            tool_call_id=tool_call_id))
        return handle.messages.append(SessionId(session_id), message)
