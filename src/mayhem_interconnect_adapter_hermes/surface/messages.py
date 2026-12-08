"""Shared native command result formatting."""

SEND_UNKNOWN = "Send outcome unavailable; it may have been accepted. A new send could duplicate the message."
_PUBLIC_ERRORS = {
    "inbox_payload_too_large": "message exceeds the inbox size limit; shorten the message and try again",
    "forbidden": "permission denied",
    "mcp_forbidden": "connection permission denied",
    "invalid_bearer_file": "bearer file unavailable or invalid",
    "stale_incarnation": "session binding is stale",
    "not_found": "requested item not found",
    "invalid_input": "invalid input",
    "idempotency_conflict": "idempotency conflict",
    "cursor_expired": "cursor expired",
    "mcp_response_unavailable": "connection unavailable",
    "mcp_session_expired": "connection session expired",
}


def command_failure(code, action):
    reason = _PUBLIC_ERRORS.get(code, "request rejected")
    if action == "send":
        return f"Send not applied: {reason}. No send was retried."
    return f"Mayhem {action} failed: {reason}."
