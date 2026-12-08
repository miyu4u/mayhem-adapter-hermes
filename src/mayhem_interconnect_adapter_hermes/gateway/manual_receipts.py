"""Coordinate transcript-backed receipts for native-tool inbox results."""

from dataclasses import dataclass, field

from ..binding import BindingError
from ..connector.adapter.interface import CallError
from ..display import nonblank as _text
from ..inbox import InboxObservation

_ACK_STAGES = {"delivered", "context_enqueued", "processed", "replied"}
_ACK_BUDGET_PER_BOUNDARY = 8


@dataclass(frozen=True)
class _Receipt:
    logical_session_id: str
    evidence: InboxObservation = field(repr=False)

    def record(self):
        witness = self.evidence
        return [self.logical_session_id, witness.call_id, witness.delivery_id, witness.row_id, witness.proof]

    @classmethod
    def from_record(cls, record):
        if not isinstance(record, list) or len(record) != 5 or not all(map(_text, record)):
            raise BindingError("invalid receipt journal entry")
        owner, call_id, delivery_id, row_id, source = record
        return cls(owner, InboxObservation(call_id, delivery_id, row_id, source))


class ManualReceipts:
    def __init__(self, scope, service, host_state, *, lock, bind, binding_error, is_unloaded):
        self.scope = scope
        self.service = service
        self.host_state = host_state
        self.lock = lock
        self.bind = bind
        self.binding_error = binding_error
        self.is_unloaded = is_unloaded
        self._pending = {}
        self._reconciling = set()

    def queue(self, session_id, tool_call_id, binding, result):
        items = result.get("items")
        if not isinstance(items, list):
            return
        ids = tuple(item["delivery_id"] for item in items if isinstance(item, dict)
                    and _text(item.get("delivery_id")))
        if not ids or len(ids) != len(set(ids)):
            return
        with self.lock:
            queue = self._pending.setdefault(session_id, {})
            if len(queue) < 128:
                queue.setdefault(tool_call_id, (binding.session_id, ids))

    def _collect_delivered(self, session_id, logical_session_id):
        """Candidate receipts only. The native row and logical binding must both match."""
        with self.lock:
            queued = tuple(self._pending.get(session_id, {}).items())
        return tuple(observation for call_id, (owner, ids) in queued
                     if owner == logical_session_id
                     for observation in self.host_state.observe_inbox(session_id, call_id, ids))

    def _consume_offer(self, session_id, logical_session_id, delivery_id):
        """Remove all offers for a confirmed delivery in this logical session."""
        offers = self._pending.get(session_id, {})
        for call_id, (owner, ids) in tuple(offers.items()):
            if owner != logical_session_id or delivery_id not in ids:
                continue
            remaining = tuple(item for item in ids if item != delivery_id)
            if remaining:
                offers[call_id] = (owner, remaining)
            else:
                del offers[call_id]

    def reconcile(self, session_id):
        """Submit only verified native receipts; retry the same body if the outcome is unknown."""
        with self.lock:
            if self.is_unloaded() or session_id in self._reconciling:
                return
            self._reconciling.add(session_id)
        try:
            self._reconcile_receipts(session_id)
        except (CallError, BindingError, OSError, ValueError):
            # A failed registration, read, or ACK cannot confirm a delivery.
            return
        finally:
            with self.lock:
                self._reconciling.discard(session_id)

    def _reconcile_receipts(self, session_id):
        saved = tuple(map(_Receipt.from_record, self.host_state.load_receipts(session_id)))
        with self.lock:
            if not saved and not self._pending.get(session_id):
                return
        binding = self.bind(session_id)
        witnesses = self._collect_delivered(session_id, binding.session_id)
        receipts = {entry.evidence.delivery_id: entry for entry in saved
                    if entry.logical_session_id == binding.session_id}
        for witness in witnesses:
            receipts.setdefault(witness.delivery_id, _Receipt(binding.session_id, witness))
        if not receipts:
            return
        if tuple(receipts.values()) != saved:
            # Persist the exact metadata before sending. Losing a response (or
            # the process) cannot turn the next attempt into new evidence.
            self.host_state.save_receipts(session_id, [r.record() for r in receipts.values()])
        observed = set(witnesses)
        attempted = 0
        for delivery_id, receipt in tuple(receipts.items()):
            if attempted == _ACK_BUDGET_PER_BOUNDARY:
                break
            witness = receipt.evidence
            if witness not in observed and witness not in self.host_state.observe_inbox(
                session_id, witness.call_id, (delivery_id,)
            ):
                continue
            attempted += 1
            try:
                result = self.service.ack_delivery(binding.context(self.scope), delivery_id, "delivered",
                                                  {"source": witness.proof, "native_session_id": session_id,
                                                   "tool_call_id": witness.call_id, "native_row_id": witness.row_id})
            except CallError as error:
                self.binding_error(session_id, binding, error)
                # Leave the same candidate pinned. A later native boundary retries it.
                break
            stage = result.get("stage")
            if (result.get("delivery_id") != delivery_id or not isinstance(stage, str)
                    or stage not in _ACK_STAGES):
                # An unrelated or malformed response is not receipt evidence.
                break
            with self.lock:
                del receipts[delivery_id]
                self.host_state.save_receipts(session_id, [r.record() for r in receipts.values()])
                self._consume_offer(session_id, binding.session_id, delivery_id)

    def in_progress(self, session_id):
        with self.lock:
            return session_id in self._reconciling

    def has_saved(self, session_id):
        return bool(self.host_state.load_receipts(session_id))

    def discard(self, session_id):
        with self.lock:
            self._pending.pop(session_id, None)

    def clear(self):
        with self.lock:
            self._pending.clear()
