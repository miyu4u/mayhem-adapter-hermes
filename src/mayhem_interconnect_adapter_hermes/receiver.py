"""Schedule inbox, manual reads and lease renewal for live host lanes."""

from contextlib import contextmanager
from dataclasses import dataclass, field
import logging
from threading import Condition, Event, Lock, RLock, Thread, current_thread
from time import monotonic

from .binding import Binding, BindingError
from .connector.adapter.interface import ActionNotApplied, CallError, InboxWait


_INTERVAL = 1.0
_HEARTBEAT = 25.0


def _id(value):
    return isinstance(value, str) and bool(value.strip())


@dataclass(eq=False)
class _Lane:
    native: str
    key: str | None
    binding: Binding
    route: object = None
    identity_only: bool = False
    cancelled: Event = field(default_factory=Event)
    sending: RLock = field(default_factory=RLock)
    beating: Lock = field(default_factory=Lock)
    due: float = 0
    heartbeat: float = field(default_factory=lambda: monotonic() + _HEARTBEAT)
    cursor: str | None = None
    resync: bool = False
    pagination_stopped: bool = False
    stale: bool = False
    recover_at: float | None = None
    retry_delay: float = 0.25
    failure: str = "stale_incarnation"
    after: int = 0

    idle_steps: int = 0
    error_steps: int = 0
    poll: InboxWait | None = None
    manual_readers: int = 0

    def interval(self, outcome, floor: float = 0):
        if outcome == "error":
            self.error_steps = min(self.error_steps + 1, 6)
            return max(floor, 2 ** (self.error_steps - 1))
        if outcome in ("idle", "items"):
            self.error_steps = 0
            self.idle_steps = min(self.idle_steps + 1, 6) if outcome == "idle" else 0
            return max(_INTERVAL, 2 ** (self.idle_steps - 1))
        return _INTERVAL

    def cancel(self):
        self.cancelled.set()
        if self.poll:
            self.poll.cancel()

    def fence(self):
        self.stale = True
        self.cancel()


class Receiver:
    def __init__(self, *, tick, heartbeat, attach, pending, adaptive=False, wait_ms=0, recover=None):
        self.tick = tick
        self.heartbeat = heartbeat
        self.attach = attach
        self.pending = pending
        self.adaptive = adaptive
        self.recover = recover
        self.wait_ms = wait_ms if type(wait_ms) is int and 0 <= wait_ms <= 30000 else 0
        self.changed = Condition()
        self.lifecycle = RLock()
        # A replaced lane still shares its predecessor's fetch/claim boundary.
        self.read_locks = tuple(Lock() for _ in range(32))
        self.lanes: dict[str, _Lane] = {}
        self.closed = False
        self._attaching = None
        self.worker = None
        self.heartbeat_worker = None

    def _read_lock(self, native):
        return self.read_locks[hash(native) % len(self.read_locks)]

    def _attach(self, native, key, binding, route, *, previous=None, identity_only=False):
        with self.lifecycle:
            with self.changed:
                if self.closed:
                    raise CallError("receiver_closed")
                old = self.lanes.get(native)
                if previous is not None and not self.owns_recovery(previous):
                    return None
                if old and key is None and old.binding.session_id != binding.session_id:
                    raise CallError("stale_incarnation")
                if old and old.binding.session_id == binding.session_id:
                    if old.binding.incarnation > binding.incarnation:
                        raise CallError("stale_incarnation")
                    if (old.binding.incarnation == binding.incarnation and old.identity_only == identity_only
                            and (route is None and key is None or key == old.key and route is old.route)):
                        return old
                lane = self._attaching = _Lane(native, key, binding, route=route, identity_only=identity_only)
            try:
                return self._install(lane, previous)
            finally:
                with self.changed:
                    self._attaching = None

    def _install(self, lane, previous):
        if not lane.identity_only:
            self.attach(lane)
        with self.changed:
            if lane.cancelled.is_set():
                raise CallError("stale_incarnation")
            if previous is not None and not self.owns_recovery(previous):
                return None
            victims = [other for other in self.lanes.values()
                       if other.native == lane.native or (lane.key and other.key == lane.key)]
            for other in victims:
                other.cancel()
                if other is not previous:
                    del self.lanes[other.native]
        # Fetches can unwind later. Finish calls already in progress before
        # handing a live route to another lane. Socket callbacks use fence().
        for other in victims:
            self._drain(other)
        with self.changed:
            if lane.cancelled.is_set():
                raise CallError("stale_incarnation")
            if previous is not None and not self.owns_recovery(previous):
                return None
            self.lanes[lane.native] = lane
            if not lane.identity_only and self.worker is None:
                self.worker = Thread(target=self._run, name="mayhem-hermes-inbox", daemon=True)
                self.worker.start()
            if (lane.key or lane.route is not None) and self.heartbeat_worker is None:
                self.heartbeat_worker = Thread(target=self._heartbeats, name="mayhem-hermes-heartbeat", daemon=True)
                self.heartbeat_worker.start()
            self.changed.notify_all()
        return lane

    def start(self, native, key, binding, route=None):
        if _id(native) and (_id(key) or route is not None):
            return self._attach(native, key, binding, route)

    def start_identity(self, native, key, binding, route=None, *, previous=None):
        """Maintain only a lease; do not attach a delivery owner or poll inbox."""
        return self._attach(native, key, binding, route, previous=previous, identity_only=True)

    def restore(self, previous, binding, *, presence_only=False, route=None):
        return self._attach(previous.native, previous.key, binding, route,
                            previous=previous, identity_only=presence_only)

    def current_lane(self, native):
        with self.changed:
            return self.lanes.get(native)

    def cancel_recovery(self, *, native=None, route=None, except_native=None, fence=False):
        with self.changed:
            for lane in self.lanes.values():
                if lane.native == except_native or (not fence and lane.recover_at is None):
                    continue
                if (native is None and route is None) or lane.native == native or (route is not None and lane.key == route):
                    lane.fence()
                    lane.recover_at = None
            self.changed.notify_all()

    def binding_failure(self, native, binding):
        with self.changed:
            lane = self.lanes.get(native)
            if lane and lane.binding is binding and lane.stale:
                return lane.failure
        return None

    def owns_recovery(self, lane):
        with self.changed:
            return not self.closed and self.lanes.get(lane.native) is lane and lane.recover_at is not None

    def _lane_error(self, lane, error, *, heartbeat=False):
        # Reusing a key can preserve the binding but replace the lane. Never
        # transfer a retired worker's failure to its replacement.
        with self.changed:
            if self.lanes.get(lane.native) is lane:
                self.binding_error(lane.native, lane.binding, error, heartbeat=heartbeat)

    def binding_error(self, native, binding, error, *, heartbeat=False):
        with self.changed:
            lane = self.lanes.get(native)
            if self.closed or not lane or lane.binding is not binding:
                return
            if error.code == "stale_incarnation":
                lane.fence()
                lane.failure = error.code
                lane.recover_at = None
            elif not lane.stale and (error.code == "inactive_session" or (heartbeat and error.code == "not_found")):
                lane.fence()
                lane.failure = "inactive_session"
                if (lane.key or lane.route is not None) and self.recover:
                    lane.recover_at = monotonic()
            self.changed.notify_all()

    def _recover_lane(self, lane):
        recover = self.recover
        if recover is None:
            return
        try:
            recover(self, lane)
        except (CallError, BindingError, OSError, ValueError) as error:
            with self.changed:
                if not self.owns_recovery(lane):
                    return
                if isinstance(error, ActionNotApplied) and error.code in {
                    "mcp_response_unavailable", "mcp_unavailable", "mcp_session_expired",
                }:
                    lane.recover_at = monotonic() + min(30, max(lane.retry_delay, error.retry_after))
                    lane.retry_delay = min(30, lane.retry_delay * 2)
                else:
                    code = (error.code if isinstance(error, CallError) else str(error)
                            if isinstance(error, BindingError) and str(error) in {
                                "binding_changed", "invalid_resume_credentials", "resume_outcome_uncertain",
                            } else "mayhem_binding_unavailable")
                    lane.failure = code
                    lane.recover_at = None
                    logging.getLogger(__name__).warning("Mayhem automatic resume: %s (see Mayhem session recovery)", code)
        else:
            with self.changed:
                if self.lanes.get(lane.native) is lane:
                    lane.recover_at = None

    @staticmethod
    def _drain(lane):
        with lane.sending:
            pass
        with lane.beating:
            pass

    def stop(self, native, *, identity_only=False):
        with self.lifecycle:
            with self.changed:
                lane = self.lanes.pop(native, None)
                if lane:
                    lane.cancel()
                self.changed.notify_all()
            if lane:
                self._drain(lane)
            return not identity_only and self.pending(native)

    def fence(self, *, route=None):
        """Retire lanes without waiting for an SDK call serviced by this thread."""
        with self.changed:
            if self._attaching is not None and (route is None or self._attaching.route is route):
                self._attaching.fence()
            for native, lane in tuple(self.lanes.items()):
                if route is None or lane.route is route:
                    lane.fence()
                    del self.lanes[native]
            self.changed.notify_all()

    def finish(self):
        """Stop workers without joining them on the host event loop."""
        with self.changed:
            self.closed = True
            self.fence()

    def close(self):
        with self.lifecycle:
            with self.changed:
                lanes = tuple(self.lanes.values())
                self.finish()
            for lane in lanes:
                self._drain(lane)
        for thread in (self.worker, self.heartbeat_worker):
            if thread and thread is not current_thread():
                thread.join(timeout=2.5)

    def _heartbeats(self):
        # A host delivery may take up to 30s; it must not consume the 60s lease.
        def deadline(lane):
            return lane.recover_at if lane.recover_at is not None else lane.heartbeat

        while True:
            with self.changed:
                if self.closed:
                    return
                lane = min((s for s in self.lanes.values() if (s.key or s.route is not None) and (not s.stale or s.recover_at is not None)),
                           key=deadline, default=None)
                if lane is None:
                    self.changed.wait()
                    continue
                delay = deadline(lane) - monotonic()
                if delay > 0:
                    self.changed.wait(min(delay, 60))
                    continue
                recovering = lane.recover_at is not None
                lane.heartbeat = monotonic() + _HEARTBEAT
            if recovering:
                self._recover_lane(lane)
                continue
            with lane.beating:
                if not lane.cancelled.is_set():
                    try:
                        self.heartbeat(lane)
                    except CallError as error:
                        self._lane_error(lane, error, heartbeat=True)

    def _run(self):
        while True:
            with self.changed:
                if self.closed:
                    return
                lane = min((s for s in self.lanes.values() if not s.stale and not s.identity_only),
                           key=lambda s: s.due, default=None)
                if lane is None:
                    self.changed.wait()
                    continue
                delay = lane.due - monotonic()
                if delay > 0:
                    self.changed.wait(min(delay, 60))
                    continue
            interval = _INTERVAL
            read = self._read_lock(lane.native)
            if read.acquire(blocking=False):
                try:
                    if not lane.cancelled.is_set() and not lane.manual_readers:
                        outcome = self.tick(self, lane)
                        if self.adaptive:
                            interval = lane.interval(outcome)
                except CallError as error:
                    self._lane_error(lane, error)
                    if self.adaptive and error.code in {"mcp_response_unavailable", "mcp_unavailable"}:
                        interval = lane.interval("error", error.retry_after)
                except (OSError, ValueError):
                    pass  # No evidence while host state is unavailable.
                finally:
                    read.release()
            lane.due = monotonic() + interval

    def fetch(self, lane, prepare_wait, read_page):
        """Run a cancellable first-page wait, or read the current cursor directly."""
        try:
            if not self.wait_ms or lane.cursor is not None:
                return read_page(lane.cursor)
            handle = prepare_wait()
            with self.changed:
                if lane.cancelled.is_set() or lane.manual_readers:
                    handle.cancel()
                    raise CallError("poll_interrupted")
                lane.poll = handle
            try:
                page = handle.run()
            finally:
                with self.changed:
                    lane.poll = None
                    interrupted = lane.cancelled.is_set() or lane.manual_readers
            if interrupted:
                raise CallError("poll_interrupted")
            return page
        except CallError as error:
            if error.code != "cursor_expired":
                raise
            if lane.resync:
                lane.pagination_stopped = True
            lane.cursor, lane.resync = None, True
            return None

    @staticmethod
    def advance(lane, page):
        """Advance only after the page's delivery claims have been processed."""
        nxt = page.get("next_cursor") if page.get("has_more") is True else None
        if page.get("has_more") is True and (not _id(nxt) or nxt == lane.cursor):
            lane.pagination_stopped = True
        if lane.cursor is not None or nxt is None:
            lane.resync = False
        lane.cursor = nxt
        return "items" if page["items"] or nxt else "idle"

    @contextmanager
    def _manual_read(self, lane):
        with self.changed:
            lane.manual_readers += 1
            if lane.poll:
                lane.poll.cancel()
        try:
            with self._read_lock(lane.native):
                yield
        finally:
            with self.changed:
                lane.manual_readers -= 1

    def manual(self, native, binding, fetch, claim, *, call_id=None):
        if not _id(native):
            raise CallError("native_session_required")
        lane = self._attach(native, None, binding, None)
        assert lane is not None
        with self._manual_read(lane):
            if lane.cancelled.is_set() or lane.stale:
                raise CallError("stale_incarnation")
            try:
                page = fetch()
                with lane.sending:
                    if lane.cancelled.is_set():
                        raise CallError("stale_incarnation")
                    return claim(lane, page, call_id)
            except CallError as error:
                if not lane.cancelled.is_set():
                    self._lane_error(lane, error)
                raise

    def context(self, native, offer):
        lane = self.current_lane(native)
        if lane is None:
            return None
        try:
            return offer(lane)
        except CallError as error:
            self._lane_error(lane, error)
        except (OSError, ValueError):
            pass  # No context can be offered without host evidence.
        return None
