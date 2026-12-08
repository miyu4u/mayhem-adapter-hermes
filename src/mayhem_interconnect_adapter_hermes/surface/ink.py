"""Ink menu, route-scoped selections, and native delivery operations."""

from threading import RLock
from uuid import uuid4

from ..display import display_value as _display
from ..display import nonblank as _text
from ..display import send_ids
from .history import render_history
from .interface import InkReference, MayhemRequest, Submit
from .messages import SEND_UNKNOWN
from .messages import command_failure as _failure

_MANUAL = "Use the mayhem model tool (list, list-cwd, list-machine, send, inbox, status) manually."
_DISCOVERY = {"send", "list", "list-cwd", "list-machine"}
_BOUND_COMMANDS = _DISCOVERY | {"next", "history", "reconnect", "text"}
_MENU = ("Mayhem: /mayhem send [recipient_session_id body] | /mayhem list | /mayhem list-cwd [cwd] | "
         "/mayhem list-machine [machine_name] | /mayhem history | /mayhem reconnect")
def _metadata(value):
    return _display(value) if _text(value) else "(missing)"



_BINDING_CHANGED = "Session binding changed; nothing sent. Start again with /mayhem send."


class InkSurface:
    def __init__(self, submit: Submit, *, configured, route_handle, session_cwd, post_card, inject_message):
        self.submit = submit
        self.configured = configured
        self.route_handle = route_handle
        self.session_cwd = session_cwd
        self._post_card = post_card
        self._inject_message = inject_message
        self.flows = {}
        self.routes = {}
        self.lock = RLock()

    def post_card(self, card, *, session_key):
        return self._post_card(card, session_key=session_key)

    def inject_message(self, text, *, session_key):
        return self._inject_message(text, session_key=session_key)

    def _send(self, native, route, recipient, body, selection=None):
        request = MayhemRequest("send", {"recipient_session_id": recipient, "text": body},
                                native, str(uuid4()), self._reference(native, route, selection))
        result = self.submit(request)
        if result.failure:
            failure = result.failure
            if failure.code == "binding_changed":
                return _BINDING_CHANGED
            if failure.code == "binding_changed_after_send":
                return "Send outcome unavailable; session binding changed. It may have been accepted."
            if failure.code == "mayhem_binding_unavailable" and not failure.outcome_unknown:
                return "Mayhem command unavailable."
            return SEND_UNKNOWN if failure.outcome_unknown else _failure(failure.code, "send")
        ids = send_ids(result.payload)
        if ids is None:
            return SEND_UNKNOWN
        message, delivery = ids
        return (f"Send accepted by broker to {_display(recipient)}; "
                f"message {_display(message)}, delivery {_display(delivery)}. "
                "Delivery and processing are not yet confirmed.")

    def _reference(self, native, route, selection=None):
        return InkReference(route, selection, self.route_handle(native, route))

    @staticmethod
    def _command_result(result, action):
        if result.failure is None:
            return result.payload
        failure = result.failure
        if failure.outcome_unknown or failure.code == "mayhem_binding_unavailable":
            return "Mayhem command unavailable."
        return _failure(failure.code, action)

    def register(self, ctx):
        flows, routes, lock = self.flows, self.routes, self.lock

        def opened(session_id=None, platform=None, **_kwargs):
            if platform != "tui" or not _text(session_id):
                return
            from gateway.session_context import bound_session_key
            route = bound_session_key()
            if not _text(route):
                return
            with lock:
                for owner, existing in tuple(routes.items()):
                    if owner != session_id and existing == route:
                        del routes[owner]
                        for key in tuple(flows):
                            if key[0] == owner:
                                del flows[key]
                routes[session_id] = route
                for key in tuple(flows):
                    if key[0] == session_id and key[1] != route:
                        del flows[key]

        def finalized(session_id=None, **_kwargs):
            with lock:
                routes.pop(session_id, None)
                for key in tuple(flows):
                    if key[0] == session_id:
                        del flows[key]

        def unloaded():
            with lock:
                routes.clear()
                flows.clear()

        def command(raw_args, *, session_id=None, session_key=None, platform=None, source=None):
            surface = ctx.session_surface() if hasattr(ctx, "session_surface") else platform
            if surface not in {"tui", "local"} or (platform and platform not in {"tui", "local"}):
                return "Mayhem menu unavailable: Ink TUI required. " + _MANUAL
            if not _text(session_id) or not _text(session_key):
                return "Mayhem menu unavailable: native session and route required. " + _MANUAL
            with lock:
                if routes.get(session_id) != session_key:
                    return "Mayhem menu unavailable: no matching Ink TUI session-open route. " + _MANUAL
                return menu(raw_args, session_id, session_key)

        def menu(raw_args, session_id, session_key):
            raw = raw_args or ""
            action, separator, arg = raw.partition(" ")
            action = action.strip().lower()
            key = (session_id, session_key)
            with lock:
                flow = flows.get(key)
                if not action:
                    return _MENU
                if action == "cancel":
                    flows.pop(key, None)
                    return "Mayhem cancelled; nothing sent."
                if action == "send" and separator:
                    flows.pop(key, None)
                if action in _BOUND_COMMANDS and not self.configured():
                    return "Mayhem is not configured. " + _MANUAL
                if action == "reconnect":
                    flows.pop(key, None)
                if action in {"history", "reconnect"}:
                    result = self.submit(MayhemRequest(action, {}, session_id,
                                                      reference=self._reference(session_id, session_key)))
                    if action == "history" and not result.failure:
                        return render_history(result.payload)
                    return self._command_result(result, action)
                if action == "send" and separator:
                    recipient, body_separator, body = arg.partition(" ")
                    if not body_separator or not recipient or any(c.isspace() for c in recipient) or not _text(body):
                        return "Usage: /mayhem send <recipient_session_id> <body>; nothing sent."
                    return self._send(session_id, session_key, recipient, body)
                if action in _DISCOVERY:
                    flows.pop(key, None)
                    operation = "list" if action == "send" else action
                    filters = {}
                    if action in {"list-cwd", "list-machine"}:
                        field = "cwd" if action == "list-cwd" else "machine_name"
                        if separator:
                            if not _text(arg):
                                return f"Enter a nonblank {field}."
                            filters[field] = arg
                        elif field == "cwd" and (cwd := self.session_cwd(session_id)):
                            filters[field] = cwd
                    flow = {"binding": None,
                            "action": operation, "filters": filters,
                            "cursor": None, "items": [], "recipient": None}
                    flows[key] = flow
                    action = "page"
                if action == "next":
                    if not flow or not flow.get("next"):
                        return "No next page."
                    flow.update(cursor=flow["next"], items=[], recipient=None)
                    action = "page"
                if action == "page" and flow:
                    operation = flow["action"]
                    args = {**flow["filters"], **({"cursor": flow["cursor"]} if flow["cursor"] else {})}
                    result = self.submit(MayhemRequest(operation, args, session_id,
                                                      reference=self._reference(session_id, session_key, flow["binding"])))
                    if result.failure:
                        failure = result.failure
                        if failure.code == "binding_changed":
                            flows.pop(key, None)
                            return _BINDING_CHANGED
                        if failure.code == "invalid_input" and operation == "list-cwd" and "cwd" not in args:
                            flows.pop(key, None)
                            return "No cwd is registered. Enter /mayhem list-cwd <cwd>."
                        return self._command_result(result, operation)
                    page = result.payload
                    flow["binding"] = result.reference
                    if not isinstance(page, dict) or "error" in page or not isinstance(page.get("items"), list):
                        return "Peer list unavailable. " + _MANUAL
                    items = [item for item in page["items"] if isinstance(item, dict)
                             and _text(item.get("session_id"))]
                    if flow["action"] == "list-machine":
                        items.sort(key=lambda item: _metadata(item.get("machine_name")))
                    flow.update(items=items, next=page.get("next_cursor"), recipient=None)
                    lines = [f"{i}. {_display(item['session_id'])} — {_metadata(item.get('introduction'))}"
                             f" | machine_name: {_metadata(item.get('machine_name'))}"
                             f" | cwd: {_metadata(item.get('cwd'))}" for i, item in enumerate(items, 1)]
                    return "Peers:\n" + "\n".join(lines) + "\n/mayhem select N" + (" | /mayhem next" if flow['next'] else "")
                if action == "select" and flow:
                    if not arg.isdigit() or not 1 <= int(arg) <= len(flow["items"]):
                        return "Invalid selection; use /mayhem select N."
                    flow["recipient"] = flow["items"][int(arg) - 1]["session_id"]
                    return "Selected " + _display(flow["recipient"]) + ". Enter /mayhem text <body>, or /mayhem cancel."
                if action == "text" and flow and flow["recipient"]:
                    if not arg.strip():
                        return "Blank message; nothing sent."
                    # Consume before invoking: retries cannot issue a second send.
                    flows.pop(key, None)
                    return self._send(session_id, session_key, flow["recipient"], arg, flow["binding"])
                return "Invalid Mayhem command or no active selection. " + _MENU
        ctx.register_hook("on_session_open", opened)
        ctx.register_hook("on_session_finalize", finalized)
        ctx.on_unload(unloaded)
        ctx.register_command("mayhem", command, description="Mayhem session menu",
                             args_hint="[send [recipient_session_id body]|list|list-cwd [cwd]|list-machine [machine_name]|history|reconnect]")
