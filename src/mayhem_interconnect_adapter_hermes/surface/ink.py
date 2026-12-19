"""Ink menu, route-scoped selections, and native delivery operations."""

from dataclasses import dataclass, replace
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
         "/mayhem list-machine [machine_name] | /mayhem select [N] | /mayhem history | /mayhem reconnect | "
         "/mayhem connections")
_BINDING_CHANGED = "Session binding changed; nothing sent. Start again with /mayhem send."
_UI_ERRORS = (OSError, RuntimeError)


@dataclass
class _Page:
    action: str
    filters: dict
    reference: InkReference
    items: list
    cursor: str | None
    next_cursor: str | None
    prompt: bool
    recipient: str | None = None


@dataclass
class _Menu:
    route: str | None
    page: _Page | None = None


def _metadata(value):
    return _display(value) if _text(value) else "(missing)"


def _peer(item):
    return (f"{_display(item['session_id'])} — {_metadata(item.get('introduction'))}"
            f" | machine_name: {_metadata(item.get('machine_name'))} | cwd: {_metadata(item.get('cwd'))}")


def _listing(page):
    lines = ["Peers:"] if page.items else ["No matching peers. Try /mayhem list."]
    lines.extend(f"{i}. {_peer(item)}" for i, item in enumerate(page.items, 1))
    if page.items:
        lines.append("/mayhem select N")
    if page.next_cursor:
        lines.append("/mayhem next")
    return "\n".join(lines)


def _connections(ctx):
    def read(name):
        query = getattr(ctx, name, None)
        try:
            return query() if query else None
        except _UI_ERRORS:
            return None

    def count(name):
        clients = read(name)
        return len(clients) if isinstance(clients, list) else "unavailable"

    client = read("turn_client")
    name = client.get("name") if isinstance(client, dict) else None
    return (f"Current turn client: {_display(name) if _text(name) else 'not reported'}\n"
            f"Current session viewers: {count('session_viewers')}\n"
            f"Gateway connections (all profiles): {count('active_clients')}")


class InkSurface:
    def __init__(self, submit: Submit, *, configured, route_handle, session_cwd, post_card, inject_message):
        self.submit = submit
        self.configured = configured
        self.route_handle = route_handle
        self.session_cwd = session_cwd
        self._post_card = post_card
        self._inject_message = inject_message
        self.menus = {}
        self.lock = RLock()

    def opened(self, session_id, key):
        """Start a fresh menu for the TUI open already classified by the host hook."""
        if not _text(session_id):
            return
        route = key if _text(key) else None
        with self.lock:
            if route:
                previous = next((sid for sid, menu in self.menus.items() if menu.route == route), None)
                if previous is not None:
                    del self.menus[previous]
            self.menus[session_id] = _Menu(route)

    def post_card(self, card, *, session_key):
        return self._post_card(card, session_key=session_key)

    def inject_message(self, text, *, session_key):
        return self._inject_message(text, session_key=session_key)

    def _send(self, native, reference, recipient, body):
        request = MayhemRequest("send", {"recipient_session_id": recipient, "text": body},
                                native, str(uuid4()), reference)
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

    @staticmethod
    def _command_result(result, action):
        if result.failure is None:
            return result.payload
        failure = result.failure
        if failure.outcome_unknown or failure.code == "mayhem_binding_unavailable":
            return "Mayhem command unavailable."
        return _failure(failure.code, action)

    def _discover(self, native, menu, action, arg, separator):
        page = menu.page
        menu.page = None
        if action in _DISCOVERY:
            prompt = action == "send"
            operation = "list" if prompt else action
            reference = InkReference(menu.route, handle=self.route_handle(native, menu.route))
            cursor = None
            filters = {}
            if action in {"list-cwd", "list-machine"}:
                field = "cwd" if action == "list-cwd" else "machine_name"
                if separator:
                    if not _text(arg):
                        return f"Enter a nonblank {field}."
                    filters[field] = arg
                elif field == "cwd" and (cwd := self.session_cwd(native)):
                    filters[field] = cwd
        else:
            operation, filters, reference = page.action, page.filters, page.reference
            cursor = page.next_cursor if action == "next" else page.cursor
            prompt = page.prompt
        args = {**filters, "cursor": cursor} if cursor else filters
        result = self.submit(MayhemRequest(operation, args, native, reference=reference))
        if result.failure:
            if result.failure.code == "binding_changed":
                return _BINDING_CHANGED
            if result.failure.code == "invalid_input" and operation == "list-cwd" and "cwd" not in args:
                return "No cwd is registered. Enter /mayhem list-cwd <cwd>."
            if action == "next":
                menu.page = replace(page, recipient=None)
            return self._command_result(result, operation)
        payload = result.payload
        if not isinstance(payload, dict) or "error" in payload or not isinstance(payload.get("items"), list):
            return "Peer list unavailable. " + _MANUAL
        items = [item for item in payload["items"] if isinstance(item, dict) and _text(item.get("session_id"))]
        if operation == "list-machine":
            items.sort(key=lambda item: _metadata(item.get("machine_name")))
        menu.page = _Page(operation, filters, replace(reference, binding=result.reference), items,
                          cursor, payload.get("next_cursor"), prompt)
        if not prompt or not items:
            return _listing(menu.page)

    def _choose(self, ctx, native, menu, page):
        ask = getattr(ctx, "ask_choice", None)
        if not ask or not page.items:
            return _listing(page)
        choices = [{"value": item["session_id"], "label": _peer(item)} for item in page.items]
        try:
            recipient = ask("Choose a Mayhem recipient", choices)
        except _UI_ERRORS:
            recipient = None
        with self.lock:
            if self.menus.get(native) is not menu or menu.page is not page:
                return "Selection expired; nothing sent. Start again with /mayhem send."
            if self.route_handle(native, menu.route) is not page.reference.handle:
                menu.page = None
                return _BINDING_CHANGED
            if not _text(recipient) or not any(recipient == item["session_id"] for item in page.items):
                return "No recipient selected; nothing sent.\n" + _listing(page)
            return self._selected(page, recipient)

    @staticmethod
    def _selected(page, recipient):
        page.recipient = recipient
        return f"Selected {_display(recipient)}. Enter /mayhem text <body>, or /mayhem cancel."

    def _progress(self, ctx, native, menu, action, reference):
        # A message handle belongs only to the command that posted it, never to a receiver.
        post = getattr(ctx, "post_message", None) if menu.route else None
        message = None
        if post:
            try:
                message = post("Checking Mayhem questions…" if action == "history" else "Reconnecting to Mayhem…")
            except _UI_ERRORS:
                pass
        result = self.submit(MayhemRequest(action, {}, native, reference=reference))
        if action == "history" and result.failure is None:
            rows = result.payload
            if not isinstance(rows, (list, tuple)):
                return "Mayhem history unavailable."
            output = render_history(rows)
            pending = sum(status == "pending" for _, _, status in rows)
            update = f"Mayhem questions pending: {pending}."
        else:
            output = update = self._command_result(result, action)
        if message is None or not message.ok:
            return output
        with self.lock:
            if self.menus.get(native) is not menu:
                return output
        try:
            message.edit(update)
        except _UI_ERRORS:
            pass
        return output

    def register(self, ctx):

        def finalized(session_id=None, **_kwargs):
            with self.lock:
                self.menus.pop(session_id, None)

        def unloaded():
            with self.lock:
                self.menus.clear()

        def command(raw_args, *, session_id=None, session_key=None, platform=None, source=None):
            surface = ctx.session_surface() if hasattr(ctx, "session_surface") else platform
            if surface not in {"tui", "local"} or (platform and platform not in {"tui", "local"}):
                return "Mayhem menu unavailable: Ink TUI required. " + _MANUAL
            if not _text(session_id):
                return "Mayhem menu unavailable: native session required. " + _MANUAL
            route = session_key if _text(session_key) else None
            action, separator, arg = (raw_args or "").partition(" ")
            action = action.strip().lower()
            reference = None
            with self.lock:
                menu = self.menus.get(session_id)
                if menu is None or menu.route != route:
                    return "Mayhem menu unavailable: no matching Ink TUI session-open route. " + _MANUAL
                if not action:
                    return _MENU
                if action == "cancel":
                    menu.page = None
                    return "Mayhem cancelled; nothing sent."
                if action == "reconnect" or (action == "send" and separator):
                    menu.page = None
                if action in _BOUND_COMMANDS and not self.configured():
                    return "Mayhem is not configured. " + _MANUAL
                page = menu.page
                if action == "send" and separator:
                    recipient, body_separator, body = arg.partition(" ")
                    if not body_separator or not recipient or any(c.isspace() for c in recipient) or not _text(body):
                        return "Usage: /mayhem send <recipient_session_id> <body>; nothing sent."
                    reference = InkReference(route, handle=self.route_handle(session_id, route))
                    return self._send(session_id, reference, recipient, body)
                elif action in _DISCOVERY or action == "next" or (action == "page" and page):
                    if action == "next" and (not page or not page.next_cursor):
                        return "No next page."
                    response = self._discover(session_id, menu, action, arg, separator)
                    if response is not None:
                        return response
                elif action == "select" and page:
                    # Supersede even an unanswered picker on this same page.
                    menu.page = replace(page, recipient=None)
                    if separator:
                        try:
                            number = int(arg) if arg.isdecimal() else 0
                        except ValueError:
                            number = 0
                        if not 1 <= number <= len(page.items):
                            return "Invalid selection; use /mayhem select N."
                        return self._selected(menu.page, page.items[number - 1]["session_id"])
                elif action == "text" and page and page.recipient:
                    if not arg.strip():
                        return "Blank message; nothing sent."
                    # Consume before invoking: retries cannot issue a second send.
                    menu.page = None
                    return self._send(session_id, page.reference, page.recipient, arg)
                elif action in {"history", "reconnect"}:
                    reference = InkReference(route, handle=self.route_handle(session_id, route))
                elif action != "connections":
                    return "Invalid Mayhem command or no active selection. " + _MENU
                page = menu.page
            # Neither the user nor the gateway event loop may have to wait for our menu lock.
            if action == "connections":
                return _connections(ctx)
            if reference is not None:
                return self._progress(ctx, session_id, menu, action, reference)
            return self._choose(ctx, session_id, menu, page)

        ctx.register_hook("on_session_finalize", finalized)
        ctx.on_unload(unloaded)
        ctx.register_command("mayhem", command, description="Mayhem session menu",
                             args_hint="[send [recipient_session_id body]|list|list-cwd [cwd]|list-machine [machine_name]|select [N]|next|text <body>|cancel|history|reconnect|connections]")
