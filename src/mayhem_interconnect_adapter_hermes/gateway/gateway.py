"""Coordinate native requests, active routes, and delivery evidence."""

import sqlite3
from collections.abc import Callable
from threading import Lock, RLock
from time import monotonic

from ..binding import BindingError
from ..connector.adapter.interface import ActionNotApplied, CallError, InboxItemTooLarge
from ..display import nonblank as _text
from ..receiver import Receiver
from ..service.service import _UNCERTAIN
from ..surface.discord.contracts import DiscordBinding, DiscordChatReference, DiscordCommandReference
from ..surface.interface import InkReference, MayhemRequest, MayhemResult
from .delivery import Delivery
from .host_state import DiscordStateStore
from .manual_receipts import ManualReceipts

_CONTEXT_CAPABILITY = "messages.receipt.context_enqueued"
_DISCOVERY = {"list", "list-cwd", "list-machine"}
_CONVERSATION = _DISCOVERY | {"send", "ask", "inbox", "reply", "status"}
_OPERATIONS = {"messages.status", "sessions.update_introduction", "topics.subscribe", "topics.publish",
               "topics.read", "topics.ack", "topics.unsubscribe"}
_ACTIONS = {
    "tools": _CONVERSATION | _OPERATIONS,
    "ink": _DISCOVERY | {"send", "history", "reconnect"},
    "discord": _DISCOVERY | {"send", "history", "reconnect", "listen"},
    "discord_chat": _CONVERSATION,
}
_LOCAL_ERRORS = (BindingError, OSError, sqlite3.Error, ValueError, TypeError, KeyError, RecursionError)
_PENDING = {"accepted", "pending", "queued", "running", "cancel_requested"}
_TERMINAL = {"succeeded", "failed", "expired", "cancelled", "canceled", "replied", "completed"}


def call_failure(error):
    return MayhemResult.failed(
        error.code, outcome_unknown=not isinstance(error, ActionNotApplied),
        details=error.details if isinstance(error, InboxItemTooLarge) else None,
    )


def _generation(binding):
    return binding.session_id, binding.incarnation


class MayhemAdapterGateway:
    def __init__(self, home, scope, service, host_state, registry, *, session_cwd=None):
        self.home = home
        self.scope = scope
        self.service = service
        self.host_state = host_state
        self.registry = registry
        self.session_cwd = session_cwd or host_state.cwd
        self.recovered = {}
        self.route_events = Lock()
        self.lock = RLock()
        self.last_heartbeat = {}
        self.unloaded = False
        self.manual_receipts = ManualReceipts(scope, service, host_state, lock=self.lock, bind=self._bound,
                                              binding_error=self._binding_error, is_unloaded=lambda: self.unloaded)
        self.receiver: Receiver | None = None
        self.presence: Receiver | None = None
        self.ink_delivery: Delivery | None = None
        self.ink_deliver: Callable[[str, str, str], object] | None = None
        self.discord_store: DiscordStateStore | None = None
        self.discord_target: str | None = None
        self.discord_receiver: Receiver | None = None
        self.receive_notice: str | None = None

    @property
    def configured(self):
        return self.service.configured

    def is_ink_open(self, native):
        return self.registry.for_native("ink", native) is not None

    def ink_reference(self, native, key):
        route = self.registry.for_native("ink", native)
        return route if route is not None and route.target == key else None

    def _attach_ink(self, route, binding, *, previous=None):
        if self.registry.resolve(route) is None:
            raise CallError("ink_route_required")
        native, key = route.native, route.target
        eligible = (key and self.receiver is not None and self.ink_delivery is not None
                    and (route.resume or not self.ink_delivery.start_turn))
        deliver = self.ink_deliver if eligible and _CONTEXT_CAPABILITY in binding.capabilities else None
        active = self.registry.open("ink", key, native, binding=_generation(binding),
                                    owner=route.owner, resume=route.resume, deliver=deliver, expected=route)
        if active is None:
            raise CallError("ink_route_required")
        reader = self.receiver or self.presence
        if reader is not None:
            if previous is not None:
                if not reader.restore(previous, binding, presence_only=self.receiver is None, route=active):
                    return None
            elif self.receiver is not None:
                reader.start(native, key, binding, route=active)
            else:
                reader.start_identity(native, key, binding, route=active)
        return active

    def _bound(self, session_id, *, recover_outbound=True, expected_route=None):
        if not self.configured or not _text(session_id) or self.unloaded:
            raise BindingError("inactive Mayhem adapter")
        with self.lock:
            route = self.registry.for_native("ink", session_id)
            if expected_route is not None and route is not expected_route:
                raise CallError("ink_route_required")
            caps = (_CONTEXT_CAPABILITY,) if route and self.receiver is not None else ()
            binding = self.service.bind(session_id, caps)
            reader = self.receiver if caps else self.presence if route else None
            failure = reader.binding_failure(session_id, binding) if reader is not None else None
            if failure:
                raise CallError(failure)
            if route:
                route = self._attach_ink(route, binding)
        if recover_outbound and binding.incarnation > 1:
            with self.lock:
                if self.recovered.get(session_id) != _generation(binding):
                    def current():
                        return self.registry.resolve(route) is not None

                    try:
                        context = binding.context(self.scope)
                        if expected_route is None:
                            self.service.recover_outbound(context)
                        elif current():
                            self.service.recover_outbound(context, current=current)
                    except (OSError, sqlite3.Error, ValueError):
                        # A damaged local journal must not disable independent bound actions.
                        # Try again on the next incarnation, not on every unrelated read.
                        pass
                    if expected_route is None or current():
                        self.recovered[session_id] = _generation(binding)
        return binding

    def _recover_route(self, source, lane):
        with self.lock:
            if (self.unloaded or self.registry.resolve(lane.route) is None
                    or source is not (self.receiver or self.presence) or not source.owns_recovery(lane)):
                return
            caps = (_CONTEXT_CAPABILITY,) if source is self.receiver else ()
            binding = self.service.bind(lane.native, caps, expected=lane.binding)
            if not source.owns_recovery(lane) or self.registry.resolve(lane.route) is None:
                return
            # Both journals are keyed by logical session and survive lane replacement.
            active = self._attach_ink(lane.route, binding, previous=lane)
            if active is not None and source is self.receiver:
                self._bound(lane.native, expected_route=active)

    def _binding_error(self, native, binding, error):
        if binding is None:
            return
        reader = self.receiver or self.presence
        if reader is not None:
            reader.binding_error(native, binding, error)

    def resume_binding(self, native):
        reader = self.receiver or self.presence
        observed = reader.current_lane(native) if reader else None
        if reader is not None and observed is not None and reader.owns_recovery(observed):
            return "Mayhem is reconnecting to the same session."
        with self.lock:
            lane = reader.current_lane(native) if reader else None
            if reader is not None and lane is not None and reader.owns_recovery(lane):
                return "Mayhem is reconnecting to the same session."
            route = self.registry.for_native("ink", native)
            if reader is not None and lane is not None and route is lane.route:
                if lane is observed:
                    reader.cancel_recovery(native=native, fence=True)
                    caps = tuple(cap for cap in lane.binding.capabilities if cap == _CONTEXT_CAPABILITY)
                    self.service.bind(native, caps, expected=lane.binding)
            else:
                self.service.invalidate(native)
            binding = self._bound(native, recover_outbound=False)
            # Reconnect must not recover unrelated outbound intents now or on the next read.
            self.recovered[native] = _generation(binding)
            if binding.incarnation == 1:
                return "Mayhem connected to a new session."
            return "Mayhem reconnected to the same session. History is retained."

    def question_history(self, binding, incoming, delivery, native):
        context = binding.context(self.scope)
        rows = []

        def category(request_id):
            try:
                result = self.service.status(context, request_id)
                if isinstance(result, dict) and result.get("request_id") == request_id:
                    status = result.get("status")
                    if isinstance(status, str):
                        if status == "uncertain":
                            return status
                        if status in _PENDING:
                            return "pending"
                        if status in _TERMINAL:
                            return "terminal"
            except CallError:
                pass
            return "unavailable"

        try:
            outgoing = self.service.request_ids(context)
            if not isinstance(outgoing, (list, tuple)):
                raise TypeError("invalid outbound history")
        except _LOCAL_ERRORS:
            outgoing = ()
            rows.append(("outgoing", None, "unavailable"))
        rows.extend(("outgoing", rid, category(rid)) for rid in outgoing if _text(rid))
        ids: set[str] = set(incoming or ())
        if incoming is None:
            rows.append(("incoming", None, "unavailable"))
        if delivery is not None:
            try:
                auto = delivery.request_ids(native, binding.session_id)
                if not isinstance(auto, (list, tuple)):
                    raise TypeError("invalid receiver history")
                ids.update(rid for rid in auto if _text(rid))
            except _LOCAL_ERRORS:
                rows.append(("automatic incoming", None, "unavailable"))
        rows.extend(("incoming", rid, category(rid)) for rid in sorted(ids))
        return rows

    def open_ink(self, session_id, route, *, resume=True):
        route = route if _text(route) else None
        if not _text(session_id) or not self.configured:
            return
        with self.route_events:
            if self.unloaded:
                return
            previous = self.registry.for_target("ink", route)
            current = self.registry.for_native("ink", session_id)
            if current is None or current.target != route or current.resume != resume:
                current = self.registry.open("ink", route, session_id, owner=object(), resume=resume)
            reader = self.receiver or self.presence
            if reader is not None and previous is not None and previous.native != session_id:
                reader.cancel_recovery(native=previous.native)
        try:
            with self.lock:
                if self.unloaded:
                    return
                if previous is not None and previous.native != session_id:
                    self._finalize(previous.native)
                active = self.ink_reference(session_id, route)
                if active is not None and active.owner is current.owner:
                    self._bound(session_id, recover_outbound=self.receiver is not None, expected_route=active)
        except (CallError, BindingError, OSError, sqlite3.Error, ValueError):
            return

    def submit(self, source, request: MayhemRequest) -> MayhemResult:
        if request.action not in _ACTIONS[source]:
            return MayhemResult.failed("invalid_input")
        if not _text(request.native_session):
            return MayhemResult.failed("native_session_required")
        needs_call = request.action in {"send", "ask"} or (source == "tools" and request.action == "inbox")
        if needs_call and not _text(request.call_id):
            return MayhemResult.failed("native_tool_call_required")
        if not self.configured:
            return MayhemResult.failed("mayhem_not_configured")
        if self.unloaded:
            return MayhemResult.failed("mayhem_binding_unavailable")
        if source == "ink":
            return self._submit_ink(request)
        if source == "discord":
            return self._submit_discord(request)
        if source == "discord_chat":
            return self._submit_chat(request)
        if request.reference is not None:
            return MayhemResult.failed("invalid_input")
        return self._submit_tools(request)

    def _submit_tools(self, request):
        action, args = request.action, dict(request.args)
        session_id, tool_call_id = request.native_session, request.call_id
        if "." in action:
            return self._bound_ops(action, args, session_id)
        binding = None
        outbound_started = False
        delegated_manual = False
        try:
            binding = self._bound(session_id)
            context = binding.context(self.scope)
            if action == "list-cwd" and "cwd" not in args:
                cwd = self.session_cwd(session_id)
                if _text(cwd):
                    args = {**args, "cwd": cwd}
            receiver, delivery = self.receiver, self.ink_delivery
            if action in {"send", "ask"}:
                outbound_started = True
                result = self.service.submit_outbound(context, tool_call_id, action, args)
            elif (action == "inbox" and receiver is not None and delivery is not None
                  and _CONTEXT_CAPABILITY in binding.capabilities):
                delegated_manual = True
                result = receiver.manual(session_id, binding, lambda: self.service.conversation(action, args, context),
                                         delivery.claim_manual, call_id=tool_call_id)
            else:
                result = self.service.conversation(action, args, context)
            if action == "inbox":
                route = self.registry.for_native("ink", session_id)
                if route and not route.deliver:
                    result = {**result, "receive_notice": "Automatic delivery unavailable. Use mayhem inbox."}
                elif self.receive_notice:
                    result = {**result, "receive_notice": self.receive_notice}
                if not delegated_manual:
                    self.manual_receipts.queue(session_id, tool_call_id, binding, result)
                    self.host_state.record_questions(session_id, binding.session_id, result.get("items"))
            return MayhemResult(result)
        except CallError as error:
            if not delegated_manual:
                self._binding_error(session_id, binding, error)
            return call_failure(error)
        except (BindingError, OSError, sqlite3.Error, ValueError, TypeError, RecursionError):
            return MayhemResult.failed("mayhem_binding_unavailable", outcome_unknown=outbound_started)

    def _submit_ink(self, request):
        reference = request.reference
        if not isinstance(reference, InkReference) or reference.handle is None:
            return MayhemResult.failed("ink_route_required")
        native = request.native_session
        with self.lock:
            route = self.ink_reference(native, reference.route)
            if route is None or route is not reference.handle:
                return MayhemResult.failed("ink_route_required")
            try:
                if request.action == "reconnect":
                    return MayhemResult(self.resume_binding(native))
                caps = (_CONTEXT_CAPABILITY,) if self.receiver else ()
                binding = self.service.bind(native, caps)
                if self.registry.resolve(route) is None:
                    return MayhemResult.failed("ink_route_required")
                identity = _generation(binding)
                if reference.binding is not None and identity != reference.binding:
                    return MayhemResult.failed("binding_changed")
                if request.action == "history":
                    incoming = self.host_state.incoming_requests(native, binding.session_id)
                    # Missing legacy evidence must not hide questions recorded by the adapter.
                    delivery = self.ink_delivery or (self.host_state if incoming is None else None)
                    return MayhemResult(self.question_history(binding, incoming, delivery, native))
                context = binding.context(self.scope)
                if request.action != "send":
                    page = self.service.conversation(request.action, request.args, context)
                    if self.registry.resolve(route) is None:
                        return MayhemResult.failed("ink_route_required")
                    return MayhemResult(page, reference=identity)
            except CallError as error:
                return call_failure(error)
            except _LOCAL_ERRORS:
                return MayhemResult.failed("mayhem_binding_unavailable")
            return self._send_ink(request, context, identity, route, caps)

    def _send_ink(self, request, context, identity, route, caps):
        args = dict(request.args)
        retrying = False
        while True:
            try:
                if self.registry.resolve(route) is None:
                    return MayhemResult.failed("ink_route_required", outcome_unknown=retrying)
                result = self.service.submit_outbound(context, request.call_id, "send", args)
                return MayhemResult(result)
            except CallError as error:
                if not retrying and isinstance(error, ActionNotApplied):
                    return call_failure(error)
                if retrying or error.code not in _UNCERTAIN:
                    return MayhemResult.failed(error.code, outcome_unknown=True)
                try:
                    current = self.service.bind(request.native_session, caps)
                except (BindingError, CallError, OSError, sqlite3.Error, ValueError, TypeError):
                    return MayhemResult.failed("mayhem_binding_unavailable", outcome_unknown=True)
                if (current.session_id, current.incarnation) != identity:
                    return MayhemResult.failed("binding_changed_after_send", outcome_unknown=True)
                retrying = True
            except (OSError, sqlite3.Error, ValueError, TypeError):
                return MayhemResult.failed("mayhem_binding_unavailable", outcome_unknown=True)

    def bind_discord(self, native, current):
        if not _text(native) or not self.configured or self.unloaded or not current():
            return MayhemResult.failed("discord_route_changed")
        try:
            binding = self.service.bind(native)
            if not current():
                return MayhemResult.failed("discord_route_changed")
            return MayhemResult(DiscordBinding(*_generation(binding)))
        except CallError as error:
            return call_failure(error)
        except _LOCAL_ERRORS:
            return MayhemResult.failed("mayhem_binding_unavailable")

    def _submit_discord(self, request):
        ref = request.reference
        if not isinstance(ref, DiscordCommandReference) or not _text(ref.key) or not ref.current():
            return MayhemResult.failed("discord_route_changed")
        native, action = request.native_session, request.action
        try:
            if action == "reconnect":
                return MayhemResult(self.resume_binding(native))
            binding = self.service.current_binding(native)
            if binding is None or ref.binding != DiscordBinding(*_generation(binding)) or not ref.current():
                return MayhemResult.failed("discord_route_changed")
            if action == "listen":
                return self._listen_discord(native, binding, ref, request.call_id)
            if action == "history":
                return MayhemResult(self.question_history(binding, (), self.discord_store, native))
            context = binding.context(self.scope)
            if action == "send":
                payload = self.service.submit_outbound(context, request.call_id, action, request.args)
            else:
                payload = self.service.conversation(action, request.args, context)
            return MayhemResult(payload)
        except CallError as error:
            return call_failure(error)
        except _LOCAL_ERRORS:
            return MayhemResult.failed("mayhem_binding_unavailable", outcome_unknown=action == "send")

    def _listen_discord(self, native, binding, ref, interaction_id):
        if not _text(interaction_id) or ref.deliver is None:
            return MayhemResult.failed("invalid_input")
        receiver, store = self.discord_receiver, self.discord_store
        if receiver is None or store is None:
            return MayhemResult.failed("discord_route_changed")
        route = self.registry.open("discord", self.discord_target, native,
                                   binding=_generation(binding), owner=ref.owner, deliver=ref.deliver)
        if not ref.current():
            self.registry.retire(route)
            return MayhemResult.failed("discord_route_changed")
        try:
            receiver.start(native, ref.key, binding, route=route)
            if not ref.current() or self.registry.resolve(route) is None:
                self._retire_discord(route)
                return MayhemResult.failed("discord_route_changed")
            store.record_listen(interaction_id, native, binding.session_id, binding.incarnation)
        except (CallError, *_LOCAL_ERRORS):
            self._retire_discord(route)
            raise
        return MayhemResult(binding.session_id)

    def _retire_discord(self, route):
        if self.registry.retire(route) and self.discord_receiver is not None:
            self.discord_receiver.fence(route=route)

    def stop_discord(self, native, owner):
        route = self.registry.for_native("discord", native)
        if route is not None and route.owner is owner:
            self._retire_discord(route)

    def fence_discord(self):
        for route in self.registry.handles("discord"):
            self._retire_discord(route)

    def finish_discord(self):
        self.fence_discord()
        if self.discord_receiver is not None:
            self.discord_receiver.finish()

    def _submit_chat(self, request):
        ref = request.reference
        if not isinstance(ref, DiscordChatReference):
            return MayhemResult.failed("discord_human_turn_required")
        native, action, args = request.native_session, request.action, dict(request.args)
        binding = None
        try:
            with self.lock:
                if not ref.admit():
                    return MayhemResult.failed("discord_human_turn_required")
                binding = self.service.bind(native)
                if action == "list-cwd" and "cwd" not in args and (cwd := self.session_cwd(native)):
                    args["cwd"] = cwd
                if not ref.current():
                    return MayhemResult.failed("discord_human_turn_required")
                context = binding.context(self.scope)
                if action in {"send", "ask"}:
                    payload = self.service.submit_outbound(context, request.call_id, action, args)
                else:
                    payload = self.service.conversation(action, args, context)
            return MayhemResult(payload)
        except CallError as error:
            # A missing recipient/request and an expired actor can both be reported as not_found.
            if error.code == "stale_incarnation" or (error.code == "not_found" and (
                    not ref.listening() or action in _DISCOVERY | {"inbox"})):
                if binding is not None:
                    self.service.invalidate(native, expected=binding)
            return call_failure(error)
        except _LOCAL_ERRORS:
            return MayhemResult.failed("mayhem_binding_unavailable", outcome_unknown=action in {"send", "ask"})

    def _bound_ops(self, action, args, session_id):
        if action == "topics.ack":
            evidence = self.host_state.topic_read_evidence(session_id, args["subscription_id"], args["delivery_id"])
            if evidence is None:
                return MayhemResult.failed("invalid_evidence")
            args = {**args, "evidence": evidence}
        binding = None
        try:
            binding = self._bound(session_id)
            return MayhemResult(self.service.operation(action, args, binding.context(self.scope)))
        except CallError as error:
            self._binding_error(session_id, binding, error)
            return call_failure(error)
        except (BindingError, OSError, ValueError, TypeError, RecursionError):
            return MayhemResult.failed("mayhem_binding_unavailable")

    def begin(self, session_id=None, **_kwargs):
        if not self.configured or not _text(session_id):
            return
        try:
            binding = self._bound(session_id)
            with self.lock:
                if self.is_ink_open(session_id):
                    return  # The receiver owns the route's heartbeat and recovery.
                now = monotonic()
                last = self.last_heartbeat.setdefault(session_id, now)
                if now - last < 30:
                    return
                self.last_heartbeat[session_id] = now
            self.service.heartbeat(binding.context(self.scope))
        except (CallError, BindingError, OSError, ValueError):
            pass

    def before_model(self, session_id=None, **_kwargs):
        self.begin(session_id)
        if _text(session_id):
            self.manual_receipts.reconcile(session_id)
            if self.receiver is not None and self.ink_delivery is not None:
                return self.receiver.context(session_id, self.ink_delivery.context)

    def end_turn(self, session_id=None, **_kwargs):
        if _text(session_id):
            self.manual_receipts.reconcile(session_id)

    def finalize(self, session_id=None, **_kwargs):
        if not self.configured or not _text(session_id):
            return
        with self.route_events:
            route = self.registry.for_native("ink", session_id)
            if route is not None:
                self.registry.retire(route)
            reader = self.receiver or self.presence
            if reader is not None:
                reader.cancel_recovery(native=session_id)
        # Fence an in-flight registration before waiting on its lifecycle lock.
        with self.lock:
            self._finalize(session_id)

    def _finalize(self, session_id):
        if self.is_ink_open(session_id):
            return  # A newer open now owns this native session.
        if self.presence is not None:
            self.presence.stop(session_id, identity_only=True)
        pending_auto = False
        if self.receiver is not None:
            pending_auto = self.receiver.stop(session_id)
        self.manual_receipts.reconcile(session_id)
        if self.manual_receipts.in_progress(session_id):
            return
        try:
            if pending_auto or self.manual_receipts.has_saved(session_id):
                # A pending proven ACK needs the logical recipient on reopen.
                self.service.invalidate(session_id)
            else:
                self.service.close(session_id)
        except (CallError, BindingError, OSError, ValueError):
            pass
        finally:
            self.last_heartbeat.pop(session_id, None)
            self.manual_receipts.discard(session_id)
            self.recovered.pop(session_id, None)

    def unload(self):
        with self.route_events:
            self.unloaded = True
            for route in self.registry.handles("ink"):
                self.registry.retire(route)
        if self.discord_receiver is not None:
            self.finish_discord()
        reader = self.receiver or self.presence
        if reader is not None:
            reader.cancel_recovery()
        with self.lock:
            self.last_heartbeat.clear()
            self.manual_receipts.clear()
        if self.receiver is not None:
            self.receiver.close()
        if self.presence is not None:
            self.presence.close()