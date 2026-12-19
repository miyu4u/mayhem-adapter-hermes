"""Observe explicit inbox results only after native session persistence."""

from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
import json
from pathlib import Path
import sqlite3


HERMES_TOOL_RESULT = "hermes:state.db:tool-result:v1"


@dataclass(frozen=True)
class InboxObservation:
    call_id: str
    delivery_id: str
    row_id: str
    # This identifies the witness format, not the result body. Never log it.
    proof: str = field(repr=False)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def observe_inbox(
    home: Path, host_session_id: str, tool_call_id: str,
    delivery_ids: tuple[str, ...],
) -> tuple[InboxObservation, ...]:
    """Return witnesses for unambiguous deliveries in the persisted tool result.

    The caller is responsible for establishing that this call was an explicit
    inbox invocation; a post-tool hook alone is not persistence evidence.
    """
    if not host_session_id or not tool_call_id or not delivery_ids:
        return ()
    db_path = home / "state.db"
    try:
        # Do not follow an alternate database selected by a symlink.
        if db_path.is_symlink() or not db_path.is_file():
            return ()
        uri = db_path.absolute().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
            rows = db.execute(
                "SELECT id, content FROM messages WHERE session_id = ? "
                "AND role = 'tool' AND tool_name = 'mayhem' AND tool_call_id = ? LIMIT 2",
                (host_session_id, tool_call_id),
            ).fetchall()
    except (OSError, sqlite3.Error, ValueError):
        return ()
    if len(rows) != 1:
        return ()
    row_id, content = rows[0]
    try:
        result = json.loads(content, object_pairs_hook=_unique_object)
    except (TypeError, ValueError, RecursionError):
        return ()
    if not isinstance(result, dict) or result.get("isError") is True or "error" in result:
        return ()
    # Production returns plain result JSON; support the native structured MCP
    # envelope as well, but never guess between two conflicting representations.
    if "structuredContent" in result:
        if "items" in result:
            return ()
        result = result["structuredContent"]
    if not isinstance(result, dict) or not isinstance(result.get("items"), list):
        return ()
    counts = Counter(
        item.get("delivery_id") for item in result["items"]
        if isinstance(item, dict) and isinstance(item.get("delivery_id"), str)
        and item.get("delivery_id")
    )
    requested = Counter(delivery_ids)
    return tuple(
        InboxObservation(tool_call_id, delivery_id, str(row_id), HERMES_TOOL_RESULT)
        for delivery_id in delivery_ids
        if delivery_id and requested[delivery_id] == 1 and counts[delivery_id] == 1
    )


def topic_read_evidence(home, session_id, subscription_id, delivery_id):
    """Find an actual read of this subscription and delivery in this native conversation."""
    db_path = home / "state.db"
    try:
        if db_path.is_symlink() or not db_path.is_file():
            return None
        with closing(sqlite3.connect(db_path.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.25)) as db:
            # Hermes persists the assistant's possibly batched calls before their tool rows.
            # A replayed page is valid; a publish result or nested payload is not a read.
            for row_id, call_id, content, calls in db.execute("""
                SELECT m.id, m.tool_call_id, m.content, (
                    SELECT a.tool_calls FROM messages a WHERE a.session_id=m.session_id
                    AND a.role='assistant' AND a.id<m.id ORDER BY a.id DESC LIMIT 1)
                FROM messages m WHERE m.session_id=? AND m.role='tool' AND m.tool_name='mayhem_topics'
                AND (SELECT count(*) FROM json_each(CASE WHEN json_valid(m.content) THEN m.content END, '$.items')
                     WHERE CASE WHEN type='object' THEN json_extract(value,'$.delivery_id') END=?)=1
                ORDER BY m.id DESC""", (session_id, delivery_id)):
                if not calls or not call_id:
                    continue
                try:
                    result = json.loads(content, object_pairs_hook=_unique_object)
                except (TypeError, ValueError, RecursionError):
                    continue
                if (not isinstance(result, dict) or not isinstance(result.get('items'), list)
                        or result.get('isError') is True or 'error' in result):
                    continue
                matches = [c for c in json.loads(calls, object_pairs_hook=_unique_object)
                           if isinstance(c, dict) and c.get("id") == call_id]
                if len(matches) == 1 and matches[0].get("function", {}).get("name") == "mayhem_topics":
                    request = json.loads(matches[0]["function"]["arguments"], object_pairs_hook=_unique_object)
                    if request.get("action") == "topics.read" and request.get("args", {}).get("subscription_id") == subscription_id:
                        return {"source": HERMES_TOOL_RESULT, "native_session_id": session_id,
                                "tool_call_id": call_id, "native_row_id": str(row_id)}
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return None
    return None
