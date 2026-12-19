from contextlib import closing
from functools import partial
import json
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory
import unittest

from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.main import create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface


class ReceiptTests(unittest.TestCase):
    def test_topic_ack_rechecks_saved_read_after_response_loss(self):
        from hermes_state import SessionDB
        from mayhem_interconnect_adapter_hermes.binding import Binding

        home = Path(self.enterContext(TemporaryDirectory()))
        scope = {'workspace': 'w', 'profile': 'p'}
        args = {'subscription_id': 's', 'delivery_id': 'd'}
        attempts = []

        def operation(action, submitted, context):
            attempts.append((action, submitted))
            if len(attempts) == 1:
                raise CallError('mcp_response_unavailable')
            return {'delivery_id': 'd'}

        def reopen():
            gateway = create_gateway(home, scope, 'role', object())
            self.addCleanup(gateway.unload)
            gateway._bound = lambda native: Binding('logical', 1, scope)
            gateway.service.operation = operation
            return gateway

        with closing(SessionDB(db_path=home / 'state.db')) as db:
            db.create_session('n', 'tui')
            request = {'action': 'topics.read', 'args': {'subscription_id': 's'}}
            calls = [{'id': 'c', 'function': {'name': 'mayhem_topics', 'arguments': json.dumps(request)}}]
            db.append_message('n', 'assistant', '', tool_calls=calls)
            reopen()._bound_ops('topics.ack', args, 'n')
            self.assertEqual(attempts, [])
            row = db.append_message('n', 'tool', '{"items":[{"delivery_id":"d"}]}',
                                    tool_name='mayhem_topics', tool_call_id='c')
        reopen()._bound_ops('topics.ack', args, 'n')
        reopen()._bound_ops('topics.ack', args, 'n')
        evidence = {'source': 'hermes:state.db:tool-result:v1', 'native_session_id': 'n',
                    'tool_call_id': 'c', 'native_row_id': str(row)}
        self.assertEqual(attempts, [('topics.ack', {**args, 'evidence': evidence})] * 2)

    def test_manual_inbox_retries_only_the_persisted_witness_until_core_confirms(self):
        home = Path(self.enterContext(TemporaryDirectory()))
        scope = {"workspace": "w", "profile": "p"}
        journals = home / "mayhem" / "bindings"

        class Peer:
            def __init__(self):
                self.registrations = []
                self.acks = []
                self.closed = []
                self.receipt_before_ack = None
                self.response = None

            def register_session(self, _scope, args):
                self.registrations.append(args)
                incarnation = len(self.registrations)
                return {"session_id": "session", "incarnation": incarnation,
                        "resume_secret": f"private-resume-{incarnation}"}

            def read_inbox(self, _context, cursor=None):
                return {"items": [{"delivery_id": "d1", "payload": "private-body"}]}

            def ack_delivery(self, context, delivery_id, stage, evidence):
                self.acks.append((context["session_id"], context["incarnation"], delivery_id, stage, evidence))
                if self.response is None:
                    saved = next(journals.glob("*.receipts.json"), None)
                    self.receipt_before_ack = saved.read_text() if saved else None
                    raise CallError("mcp_response_unavailable")
                return self.response

            def close_session(self, context):
                self.closed.append(context["session_id"])
                return {}

        peer = Peer()
        gateway = create_gateway(home, scope, "role", peer)
        self.addCleanup(gateway.unload)
        tool = HermesToolsSurface(partial(gateway.submit, "tools"))
        result = tool.handle({"action": "inbox", "args": {}}, session_id="h1", tool_call_id="c1")
        self.assertEqual(json.loads(result)["items"], [{"delivery_id": "d1", "payload": "private-body"}])
        db = self.enterContext(closing(sqlite3.connect(home / "state.db")))
        with db:
            db.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY, session_id, role, tool_name, tool_call_id, content)")

        gateway.end_turn("h1")
        self.assertEqual(peer.acks, [], "returning a tool result is not evidence of persistence")
        with db:
            db.execute("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)", (17, "h1", "tool", "mayhem", "c1", result))
        gateway.end_turn("h1")

        evidence = {"source": "hermes:state.db:tool-result:v1", "native_session_id": "h1",
                    "tool_call_id": "c1", "native_row_id": "17"}
        first_ack = ("session", 1, "d1", "delivered", evidence)
        resumed_ack = ("session", 2, "d1", "delivered", evidence)
        self.assertEqual(peer.acks, [first_ack])
        journal, = journals.glob("*.receipts.json")
        self.assertEqual(stat.S_IMODE(journal.stat().st_mode), 0o600)
        saved = journal.read_text()
        self.assertEqual(peer.receipt_before_ack, saved, "the receipt must survive a lost ACK response")
        self.assertEqual(json.loads(saved), [["session", "c1", "d1", "17", "hermes:state.db:tool-result:v1"]])

        with db:
            db.execute("UPDATE messages SET id=23 WHERE id=17")
        gateway.finalize("h1")
        self.assertEqual(peer.acks, [first_ack], "finalizing must not acknowledge a replacement row")
        self.assertEqual(peer.closed, [], "a pending receipt must keep its recipient resumable")
        self.assertEqual(journal.read_text(), saved)

        reopened = create_gateway(home, scope, "role", peer)
        self.addCleanup(reopened.unload)
        reopened.before_model("h1")
        self.assertEqual(peer.acks, [first_ack], "a different row with identical content is not the pinned witness")
        self.assertEqual(journal.read_text(), saved)
        self.assertEqual(len(peer.registrations), 2)
        resume = peer.registrations[-1]
        self.assertEqual((resume["resume_session_id"], resume["resume_secret"]), ("session", "private-resume-1"))

        with db:
            db.execute("UPDATE messages SET id=17 WHERE id=23")
        for response in ({"delivery_id": "other", "stage": "delivered"},
                         {"delivery_id": "d1", "stage": "accepted"}):
            with self.subTest(response=response):
                peer.response = response
                attempts = len(peer.acks)
                reopened.before_model("h1")
                self.assertEqual(peer.acks[attempts:], [resumed_ack])
                self.assertEqual(journal.read_text(), saved)

        peer.response = {"delivery_id": "d1", "stage": "delivered", "recorded": False}
        reopened.before_model("h1")
        self.assertFalse(journal.exists())
        reopened.end_turn("h1")
        self.assertEqual(peer.acks, [first_ack, resumed_ack, resumed_ack, resumed_ack])
