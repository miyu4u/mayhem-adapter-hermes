"""Render the command surfaces' question history."""

from ..display import display_value


def render_history(rows):
    lines = ["Mayhem history:"]
    lines.extend(f"{direction}: {status}" if request_id is None
                 else f"{direction} {display_value(request_id)}: {status}"
                 for direction, request_id, status in rows)
    return "\n".join(lines)
