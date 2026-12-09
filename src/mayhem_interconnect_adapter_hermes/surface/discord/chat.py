"""Native Hermes tool correlation for Discord-enabled profiles."""

from contextvars import ContextVar

from ...display import nonblank as _text
from ..interface import MayhemRequest, MayhemResult, Submit
from .contracts import DiscordChatReference
from .turns import session_env


def _local_session(native):
    platform = session_env("PLATFORM")
    if not _text(native) or session_env("ID") != native:
        return False
    if platform:
        return platform == "local"
    return session_env("SOURCE") in {"tui", "cli", "desktop", "acp", "oneshot"}


def register_chat(ctx, route, *, submit: Submit, tool, parse, render, is_enrolled, enrolled):
    turns = route.turns
    call: ContextVar[tuple[str, str, str] | None] = ContextVar("mayhem_discord_call", default=None)

    def around(tool_name, session_id, turn_id, tool_call_id, next_call):
        if tool_name != "mayhem":
            return next_call()
        token = call.set((session_id, turn_id, tool_call_id))
        try:
            return next_call()
        finally:
            call.reset(token)

    def failure(code):
        return render(None, MayhemResult.failed(code))

    def handle(arguments, *, session_id=None, tool_call_id=None):
        native = session_id
        if not _text(native):
            return failure("discord_human_turn_required")
        local = _local_session(native)
        observed = call.get()
        turn_id = None
        if local:
            if observed and observed[0] != native:
                return failure("invalid_tool_correlation")
            call_id = observed[2] if observed else tool_call_id
            if is_enrolled(native):
                return enrolled(arguments, session_id=native, tool_call_id=call_id)
        else:
            if not observed or observed[0] != native or not all(map(_text, observed[1:])):
                return failure("discord_human_turn_required")
            _, turn_id, call_id = observed
        parsed = parse(arguments)
        if parsed is None:
            return failure("invalid_input")
        action, args = parsed
        if action in {"ask", "send"} and not _text(call_id):
            return failure("native_tool_call_required")

        def current():
            return local or (not ctx.turn_origin() and not ctx.in_delegated_child()
                             and not ctx.fork_origin() and turns.permits(native, turn_id))

        def listening():
            active = route.active
            return bool(active and active[0] == native)

        request = MayhemRequest(action, args, native, call_id, DiscordChatReference(current, current, listening))
        return render(action, submit(request))

    ctx.register_hook("pre_gateway_dispatch", turns.observe)
    ctx.register_hook("post_gateway_admission", turns.admit)
    ctx.register_hook("pre_llm_call", turns.begin)
    ctx.register_hook("on_session_end", turns.end)
    ctx.register_tool("mayhem", "mayhem", tool, handle, description=tool["description"])
    ctx.register_middleware("tool_execution", around)
