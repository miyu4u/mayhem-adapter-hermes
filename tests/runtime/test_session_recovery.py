from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
import unittest
from unittest.mock import patch

from mayhem_interconnect_adapter_hermes.binding import BindingError
from mayhem_interconnect_adapter_hermes.main import create_gateway, configure_ink_receiver
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import ActionNotApplied, CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from connector_fixture import ToolPeer


SCOPE = {"workspace": "fixture", "profile": "fixture"}


class Peer(MCPAdapter):
    def __init__(self):
        super().__init__(ToolPeer(lambda *args: self.call(*args)))
        self.incarnation = 0
        self.heartbeat_error = None
        self.resume_error = None
        self.offline_once = False
        self.calls = []
        self.entered = Event()
        self.release = Event()
        self.release.set()

    def call(self, tool, action, args, context):
        self.calls.append((action, args, context))
        if action == "sessions.register":
            if self.offline_once:
                self.offline_once = False
                raise ActionNotApplied("mcp_response_unavailable")
            if self.incarnation:
                assert args["resume_session_id"] == "original-logical-id"
                assert args["resume_secret"] == f"proof-{self.incarnation}"
                self.entered.set()
                assert self.release.wait(3)
                if self.resume_error:
                    raise self.resume_error
            self.incarnation += 1
            return {"session_id": "original-logical-id", "incarnation": self.incarnation,
                    "resume_secret": f"proof-{self.incarnation}"}
        if action == "sessions.heartbeat" and self.heartbeat_error:
            raise ActionNotApplied(self.heartbeat_error)
        return {"items": [], "has_more": False}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.peer = Peer()
        home = Path(self.enterContext(TemporaryDirectory()))
        self.adapter = create_gateway(home, SCOPE, "", self.peer)
        self.reader = configure_ink_receiver(self.adapter, lambda *_a, **_k: None, None, False)
        self.addCleanup(self.adapter.unload)
        self.enterContext(patch("mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT", 0.03))
        self.adapter.open_ink("native", "route")
        self.original = self.adapter.service.current_binding("native")

    def wait_for(self, predicate):
        deadline = monotonic() + 3
        while not predicate():
            self.assertLess(monotonic(), deadline)
            sleep(0.01)

    def test_expiry_recovers_same_route_without_host_input_and_retries_only_not_applied(self):
        self.peer.heartbeat_error = "mcp_response_unavailable"
        self.wait_for(lambda: any(c[0] == "sessions.heartbeat" for c in self.peer.calls))
        self.assertEqual(self.peer.incarnation, 1)
        self.peer.heartbeat_error = "inactive_session"
        self.peer.offline_once = True
        self.peer.release.clear()
        try:
            self.assertTrue(self.peer.entered.wait(3))
            self.assertEqual(self.reader.current_lane("native").failure, "inactive_session")
            self.assertIn("reconnecting", self.adapter.resume_binding("native"))
            self.peer.heartbeat_error = None
        finally:
            self.peer.release.set()
        self.wait_for(lambda: any(c[0] == "inbox" and c[2]["incarnation"] == 2 for c in self.peer.calls))
        self.wait_for(lambda: any(c[0] == "sessions.heartbeat" and c[2]["incarnation"] == 2 for c in self.peer.calls))
        self.assertEqual(self.reader.current_lane("native").binding.session_id, self.original.session_id)
        self.assertEqual(sum(c[0] == "sessions.register" for c in self.peer.calls), 3)

    def test_previous_owner_does_not_resume(self):
        self.peer.heartbeat_error = "stale_incarnation"
        lane = self.reader.current_lane("native")
        self.assertTrue(lane.cancelled.wait(3))
        with self.assertRaisesRegex(CallError, "stale_incarnation"):
            self.adapter._bound("native")
        self.assertFalse(self.peer.entered.is_set())

    def test_lost_resume_reply_persists_uncertain_state(self):
        self.peer.heartbeat_error = "not_found"
        self.peer.resume_error = CallError("mcp_response_unavailable")
        self.wait_for(lambda: self.reader.binding_failure("native", self.original) == "resume_outcome_uncertain")
        with self.assertRaisesRegex(CallError, "resume_outcome_uncertain"):
            self.adapter._bound("native")
        with self.assertRaisesRegex(RuntimeError, "resume_outcome_uncertain"):
            self.adapter.resume_binding("native")
        self.assertEqual(sum(c[0] == "sessions.register" for c in self.peer.calls), 2)
        self.assertEqual(len(list((self.adapter.home / "mayhem").rglob("*.resume"))), 1)
        reopened = create_gateway(self.adapter.home, SCOPE, "", self.peer)
        self.addCleanup(reopened.unload)
        with self.assertRaisesRegex(BindingError, "resume_outcome_uncertain"):
            reopened._bound("native")
        self.assertEqual(sum(c[0] == "sessions.register" for c in self.peer.calls), 2)

    def test_invalid_proof_and_expired_window_remain_diagnostic(self):
        self.peer.resume_error = ActionNotApplied("resume_unavailable")
        self.peer.heartbeat_error = "inactive_session"
        self.wait_for(lambda: self.reader.binding_failure("native", self.original) == "resume_unavailable")
        path = self.adapter.service.bindings._path("native")
        path.write_text("{}")
        with self.assertRaisesRegex(RuntimeError, "invalid_resume_credentials"):
            self.adapter.resume_binding("native")
        self.assertEqual(sum(c[0] == "sessions.register" for c in self.peer.calls), 2)
        self.assertEqual(path.read_text(), "{}")

    def test_finalize_while_resume_is_in_flight_never_starts_replacement_lane(self):
        self.peer.heartbeat_error = "inactive_session"
        self.peer.release.clear()
        try:
            self.assertTrue(self.peer.entered.wait(3))
            lane = self.reader.current_lane("native")
            close = Thread(target=self.adapter.finalize, args=("native",))
            close.start()
            self.wait_for(lambda: lane.recover_at is None)
        finally:
            self.peer.release.set()
        close.join(3)
        self.assertFalse(close.is_alive())
        self.assertIsNone(self.reader.current_lane("native"))
        self.assertFalse(any(c[0] == "inbox" and c[2]["incarnation"] == 2 for c in self.peer.calls))
