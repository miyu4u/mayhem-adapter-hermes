"""Coordinate page reads, durable host claims, and transcript-backed acknowledgements."""

from collections import Counter

from ..connector.adapter.interface import CallError
from ..display import block, nonblank


_BATCH = 16
_NOTICE = ("Some deliveries are held for recovery. Inspect the current conversation and use "
           "mayhem inbox to check again; held messages will not be injected a second time.")
_CURSOR_NOTICE = "Automatic inbox pagination stopped after an invalid or expired cursor. Use mayhem inbox."
_STAGES = ("delivered", "context_enqueued", "processed", "replied")
_CARD_REFUSALS = {"invalid_target", "invalid_card", "rate_limited", "consent_required",
                  "no_conversation", "gateway_unavailable", "on_event_loop", "group_not_allowed"}


class Delivery:
    def __init__(self, service, store, registry, *, start_turn=False, discord=None):
        self.service = service
        self.store = store
        self.registry = registry
        self.start_turn = start_turn
        self.discord = discord
        self.journal = discord if discord is not None else store

    def _route(self, lane):
        if lane.cancelled.is_set() or lane.route is None:
            return None
        route = self.registry.resolve(lane.route)
        if (route is None or route.native != lane.native
                or route.binding != (lane.binding.session_id, lane.binding.incarnation)):
            return None
        if self.discord is not None:
            return route if route.kind == "discord" else None
        return route if route.kind == "ink" and route.target == lane.key else None

    def _live(self, lane):
        return not lane.cancelled.is_set() and (lane.route is None or self._route(lane) is not None)

    def attach(self, lane):
        lane.binding.context(self.store.scope)
        if not self._live(lane):
            raise CallError("stale_incarnation")
        self.journal.attach(lane)

    def pending(self, native):
        return self.journal.pending(native)

    def request_ids(self, native, logical):
        return self.journal.request_ids(native, logical)

    def heartbeat(self, lane):
        if self._live(lane):
            self.service.heartbeat(lane.binding.context(self.store.scope))

    def tick(self, receiver, lane):
        if not self._live(lane):
            return None
        context = lane.binding.context(self.store.scope)
        if self.discord is None:
            self._reconcile(lane, context)
        else:
            self.discord.verify_owner(lane)
        route = self._route(lane)
        if not lane.key or lane.pagination_stopped or route is None or route.deliver is None:
            return None
        page = receiver.fetch(lane, lambda: self.service.prepare_inbox_wait(context, receiver.wait_ms),
                              lambda cursor: self.service.read_inbox(context, cursor))
        if not self._live(lane) or not isinstance(page, dict) or not isinstance(page.get("items"), list):
            return None
        self.auto(lane, page["items"])
        return receiver.advance(lane, page)

    def auto(self, lane, items):
        logical = lane.binding.session_id
        ids = Counter(i["delivery_id"] for i in items if isinstance(i, dict) and nonblank(i.get("delivery_id")))
        if not ids:
            return
        unclaimed = self.journal.unclaimed(lane, ids)
        if not unclaimed:
            return
        for item in items:
            if not isinstance(item, dict) or not nonblank(d := item.get("delivery_id")) or d not in unclaimed:
                continue
            if item.get("recipient_session_id", logical) != logical:
                continue
            text = block(item)
            if text is None:
                continue
            with lane.sending:
                route = self._route(lane)
                if route is None or route.deliver is None:
                    return
                if self.discord is not None:
                    first = self.discord.claim_post(lane, item)
                else:
                    kind = "wake" if self.start_turn else "card"
                    first = self.store.claim_auto(lane, item, kind, text)
                if not first:
                    continue
                # The owner check in the claim transaction guards the reservation.
                # Recheck BOTH fences after commit, just before dispatch. Never hold
                # a registry lock or a write transaction across the host callback.
                try:
                    self.journal.verify_owner(lane)
                except CallError:
                    if self.discord is None:
                        # The claim is committed, but this lane never called the host.
                        self.store.manual_only(logical, d)
                    raise
                route = self._route(lane)
                if route is None:
                    if self.discord is None:
                        self.store.manual_only(logical, d)
                    return
                if self.discord is not None:
                    try:
                        receipt = route.deliver(text, f"delivery:{logical}:{d}", lane)
                    except Exception:
                        continue  # The SDK may already have posted. Never repost.
                    if receipt:
                        self.discord.record_post(logical, d, *receipt)
                    continue
                try:
                    result = route.deliver(text, d, lane.key)
                except Exception:
                    continue  # The host may have enqueued the card/notification.
                if (not self.start_turn and isinstance(result, dict) and result.get("ok") is False
                        and result.get("certain") is not False and result.get("error") in _CARD_REFUSALS):
                    self.store.manual_only(logical, d)

    def claim_manual(self, lane, page, call_id):
        if not self._live(lane):
            raise CallError("stale_incarnation")
        items = page.get("items")
        if not isinstance(items, list):
            return page
        kept, held = self.store.claim_manual(lane, items, call_id)
        result = {**page, "items": kept}
        if held or lane.pagination_stopped:
            result["recovery_notice"] = _NOTICE if held else _CURSOR_NOTICE
        return result

    def context(self, lane):
        if not lane.key or self._route(lane) is None or self.discord is not None:
            return None
        text = self.store.offer_context(lane)
        return text if self._live(lane) else None

    def _reconcile(self, lane, context):
        rows = self.store.candidates(lane, lane.after, _BATCH)
        if not rows and lane.after:
            lane.after = 0
            rows = self.store.candidates(lane, 0, _BATCH)
        for row in rows:
            if not self._live(lane):
                return
            lane.after = row["rowid"]
            witness = self.store.pin_witness(lane, row)
            if witness is None:
                continue
            d = row["delivery"]
            evidence = {"native_session_id": lane.native, "native_row_id": str(witness)}
            if row["kind"] == "manual":
                stage = "delivered"
                evidence.update(source="hermes:state.db:tool-result:v1", tool_call_id=row["call_id"])
            else:
                stage = "context_enqueued"
                evidence.update(source="hermes:state.db:context:v1", logical_session_id=context["session_id"],
                                incarnation=context["incarnation"], delivery_id=d)
            if not self._live(lane):
                return
            ack = self.service.ack_delivery(context, d, stage, evidence)
            if (isinstance(ack, dict) and ack.get("delivery_id") == d
                    and ack.get("stage") in _STAGES[_STAGES.index(stage):]):
                self.store.complete(lane, row, witness)
