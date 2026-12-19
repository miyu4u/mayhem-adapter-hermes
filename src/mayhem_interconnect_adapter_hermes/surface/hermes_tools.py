"""Hermes tool schemas, native call correlation, and JSON rendering."""

import json
from contextvars import ContextVar

from .. import topics
from ..display import manual_page, normalized_cwd
from ..display import nonblank as _text
from ..schema import argument_shapes
from .interface import MayhemRequest, Submit

ACTIONS = {
    "list": ((), ("cursor", "machine_name", "cwd")),
    "list-cwd": ((), ("cursor", "cwd")),
    "list-machine": ((), ("cursor", "machine_name")),
    "send": (("recipient_session_id", "text"), ()),
    "ask": (("recipient_session_id", "text"), ()),
    "inbox": ((), ("cursor",)),
    "reply": (("request_id", "text"), ()),
    "status": (("request_id",), ()),
}


def _conversation_args_schema():
    return argument_shapes(
        ACTIONS,
        {key: {"type": "string", "minLength": 1}
         for required, optional in ACTIONS.values() for key in required + optional},
        (
            "Use {} for list-cwd in this directory. list: optional cursor, machine_name and cwd; "
            "list-cwd: optional cursor and cwd; list-machine: optional cursor and machine_name; "
            "inbox: optional cursor; send/ask: recipient_session_id and text; "
            "reply: request_id and text; status: request_id."
        ),
    )


TOOL = {
    "name": "mayhem",
    "description": (
        "With a recipient_session_id, use send for a one-way message or ask for a tracked request. "
        "To find a recipient, use list for this scope, list-cwd with empty args for this directory, "
        "or list-machine for a device. Read deliveries with inbox, answer with reply on the original "
        "request_id, and use status with that ID to read the request state and result."
    ),
    "parameters": {
        "type": "object", "additionalProperties": False,
        "properties": {
            "action": {"type": "string", "enum": list(ACTIONS)},
            "args": _conversation_args_schema(),
        },
        "required": ["action", "args"],
    },
}
OPS_ARGUMENTS = {
    "messages.status": "message_id",
    "sessions.update_introduction": "introduction",
}
OPS_TOOL = {
    "name": "mayhem_ops",
    "description": "Inspect delivery status for a message you sent, or update this session's introduction.",
    "parameters": {
        "type": "object",
        "additionalProperties": False,
        "required": ["action", "args"],
        "properties": {
            "action": {"type": "string", "enum": list(OPS_ARGUMENTS)},
            "args": argument_shapes(
                {action: ((key,), ()) for action, key in OPS_ARGUMENTS.items()},
                {key: {"type": "string", "minLength": 1} for key in OPS_ARGUMENTS.values()},
                "messages.status requires message_id; sessions.update_introduction requires introduction.",
            ),
        },
    },
}
_RESERVED = {"resume_secret", "claim_proof", "proof", "proof_digest", "evidence",
             "evidence_digest", "bearer", "token", "authorization"}


def _public(value):
    if isinstance(value, dict):
        return {key: _public(item) for key, item in value.items() if key.lower() not in _RESERVED}
    if isinstance(value, list):
        return [_public(item) for item in value]
    return value


def _failure(code):
    return json.dumps({"error": code})


def conversation_arguments(arguments):
    if not isinstance(arguments, dict) or arguments.keys() != {"action", "args"}:
        return None
    action, args = arguments["action"], arguments["args"]
    if not isinstance(action, str) or action not in ACTIONS or not isinstance(args, dict):
        return None
    required, optional = ACTIONS[action]
    if set(required) - args.keys() or args.keys() - set(required + optional) or not all(map(_text, args.values())):
        return None
    return action, args


def render_result(action, result):
    if result.failure is not None:
        return json.dumps({"error": result.failure.code, **result.failure.details})
    payload = manual_page(result.payload) if action == "inbox" else result.payload
    return json.dumps(_public(payload), ensure_ascii=False)


class HermesToolsSurface:
    def __init__(self, submit: Submit, *, ctx=None, remember_cwd=None):
        self.ctx = ctx
        self.remember_cwd = remember_cwd
        self.submit = submit
        self._tool_call: ContextVar[tuple[str | None, str | None] | None] = ContextVar("mayhem_tool_call", default=None)

    def register(self, ctx):
        ctx.register_tool("mayhem", "mayhem", TOOL, self.handle, description=TOOL["description"])
        ctx.register_tool("mayhem_ops", "mayhem", OPS_TOOL, self.handle_ops, description=OPS_TOOL["description"])
        ctx.register_tool("mayhem_topics", "mayhem", topics.TOOL, self.handle_topics,
                          description=topics.TOOL["description"])
        ctx.register_middleware("tool_execution", self.around_tool)

    def around_tool(self, tool_name, session_id, tool_call_id, next_call):
        if tool_name != "mayhem":
            return next_call()
        token = self._tool_call.set((session_id, tool_call_id))
        try:
            return next_call()
        finally:
            self._tool_call.reset(token)

    def handle(self, arguments, *, session_id=None, tool_call_id=None):
        parsed = conversation_arguments(arguments)
        if parsed is None:
            return _failure("invalid_input")
        action, args = parsed
        native = self._tool_call.get()
        if native is not None:
            if native[0] != session_id:
                return _failure("invalid_tool_correlation")
            tool_call_id = native[1]
        if not _text(session_id):
            return _failure("native_session_required")
        if action in {"send", "ask", "inbox"} and not _text(tool_call_id):
            return _failure("native_tool_call_required")
        if (action == "list-cwd" and "cwd" not in args and native is not None and self.ctx is not None
                and self.ctx.session_surface() in ("cli", "tui", "desktop", "acp")):
            cwd = normalized_cwd(self.ctx.session_cwd())
            if cwd:
                args = {**args, "cwd": cwd}
                if self.remember_cwd:
                    self.remember_cwd(session_id, cwd)
        return render_result(action, self.submit(MayhemRequest(action, args, session_id, tool_call_id)))

    def _operation(self, action, args, session_id):
        if not _text(session_id):
            return _failure("native_session_required")
        return render_result(action, self.submit(MayhemRequest(action, args, session_id)))

    def handle_ops(self, arguments, *, session_id=None, **_kwargs):
        if not isinstance(arguments, dict) or arguments.keys() != {"action", "args"}:
            return _failure("invalid_input")
        action, args = arguments["action"], arguments["args"]
        key = OPS_ARGUMENTS.get(action) if isinstance(action, str) else None
        if not key or not isinstance(args, dict) or args.keys() != {key} or not _text(args[key]):
            return _failure("invalid_input")
        return self._operation(action, args, session_id)

    def handle_topics(self, arguments, *, session_id=None, **_kwargs):
        if not isinstance(arguments, dict) or arguments.keys() != {"action", "args"}:
            return _failure("invalid_input")
        action, args = arguments["action"], arguments["args"]
        if not isinstance(action, str) or action not in topics.FIELDS or not isinstance(args, dict):
            return _failure("invalid_input")
        required, optional = topics.FIELDS[action]
        if required - args.keys() or args.keys() - (required | optional):
            return _failure("invalid_input")
        if action == "topics.ack" and (args["stage"] != "delivered" or not all(map(_text, args.values()))):
            return _failure("invalid_input")
        return self._operation(action, args, session_id)
