from contextlib import closing
from dataclasses import FrozenInstanceError
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from mayhem_interconnect_adapter_hermes import inbox


class InboxObservationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)
        with closing(sqlite3.connect(self.home / "state.db")) as db, db:
            db.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, session_id TEXT NOT NULL, "
                       "role TEXT NOT NULL, content TEXT, tool_call_id TEXT, tool_name TEXT, timestamp REAL NOT NULL)")

    def insert(self, content, session="session", role="tool", name="mayhem", call="call"):
        with closing(sqlite3.connect(self.home / "state.db")) as db, db:
            db.execute("INSERT INTO messages (session_id, role, tool_name, tool_call_id, content, timestamp) "
                       "VALUES (?, ?, ?, ?, ?, 1)", (session, role, name, call, content))

    def observe(self, ids=("delivery",), session="session", call="call"):
        return inbox.observe_inbox(self.home, session, call, ids)

    def test_plain_result_witness_has_no_body_and_is_immutable(self):
        self.insert(json.dumps({"items": [{"delivery_id": "delivery", "body": "private body"}]}))
        (observed,) = self.observe()
        self.assertEqual((observed.call_id, observed.delivery_id, observed.row_id), ("call", "delivery", "1"))
        self.assertEqual(observed.proof, "hermes:state.db:tool-result:v1")
        self.assertNotIn("private body", repr(observed))
        self.assertNotIn(observed.proof, repr(observed))
        with self.assertRaises(FrozenInstanceError):
            observed.row_id = "2"

    def test_structured_response_and_missing_delivery(self):
        self.insert(json.dumps({"structuredContent": {"items": [{"delivery_id": "delivery"}]}}))
        self.assertEqual([x.delivery_id for x in self.observe(("missing", "delivery"))], ["delivery"])

    def test_wrong_identity_or_tool_never_counts(self):
        for session, role, name, call in [("other", "tool", "mayhem", "call"),
                                         ("session", "assistant", "mayhem", "call"),
                                         ("session", "tool", "other", "call"),
                                         ("session", "tool", "mayhem", "other")]:
            self.insert('{"items":[{"delivery_id":"delivery"}]}', session, role, name, call)
        self.assertEqual(self.observe(), ())

    def test_duplicate_rows_are_ambiguous(self):
        for _ in range(2):
            self.insert('{"items":[{"delivery_id":"delivery"}]}')
        self.assertEqual(self.observe(), ())

    def test_topic_ack_requires_a_persisted_read_for_this_subscription_and_delivery(self):
        calls = [{"id": "read", "function": {"name": "mayhem_topics", "arguments": json.dumps({
            "action": "topics.read", "args": {"subscription_id": "sub"}
        })}}]
        with closing(sqlite3.connect(self.home / "state.db")) as db, db:
            db.execute("ALTER TABLE messages ADD COLUMN tool_calls TEXT")
            db.execute("INSERT INTO messages(session_id,role,tool_calls,timestamp) VALUES (?,?,?,1)",
                       ("session", "assistant", json.dumps(calls)))

        def evidence(session, sub, delivery):
            return inbox.topic_read_evidence(self.home, session, sub, delivery)

        self.assertIsNone(evidence("session", "sub", "target"))
        self.insert(json.dumps({"items": [{"delivery_id": "target", "payload": {"delivery_id": "nested"}}]}),
                    name="mayhem_topics", call="read")
        self.assertEqual(evidence("session", "sub", "target"), {
            "source": "hermes:state.db:tool-result:v1", "native_session_id": "session",
            "tool_call_id": "read", "native_row_id": "2",
        })
        for who, sub, item in [("other", "sub", "target"), ("session", "different", "target"),
                               ("session", "sub", "nested")]:
            self.assertIsNone(evidence(who, sub, item))
        with closing(sqlite3.connect(self.home / "state.db")) as db, db:
            calls[0]["function"]["arguments"] = '{"action":"topics.publish","args":{"subscription_id":"sub"}}'
            db.execute("UPDATE messages SET tool_calls=? WHERE role='assistant'", (json.dumps(calls),))
        self.assertIsNone(evidence("session", "sub", "target"))

    def test_duplicate_deliveries_remain_pending_individually(self):
        self.insert(json.dumps({"items": [{"delivery_id": "delivery"}, {"delivery_id": "delivery"},
                                         {"delivery_id": "other"}]}))
        self.assertEqual([x.delivery_id for x in self.observe(("delivery", "other"))], ["other"])
        self.assertEqual(self.observe(("other", "other")), ())

    def test_invalid_or_ambiguous_results_do_not_prove_a_delivery(self):
        cases = {
            "malformed JSON": "not json",
            "non-object result": "[]",
            "non-list items": '{"items":{"delivery_id":"delivery"}}',
            "duplicate items key": '{"items":[{"delivery_id":"delivery"}],"items":[{"delivery_id":"other"}]}',
            "conflicting result shapes": ('{"items":[{"delivery_id":"delivery"}],'
                                         '"structuredContent":{"items":[{"delivery_id":"other"}]}}'),
            "MCP error with items": '{"isError":true,"items":[{"delivery_id":"delivery"}]}',
            "native error with items": '{"error":"unavailable","items":[{"delivery_id":"delivery"}]}',
        }
        for reason, content in cases.items():
            with self.subTest(reason=reason):
                with closing(sqlite3.connect(self.home / "state.db")) as db, db:
                    db.execute("DELETE FROM messages")
                self.insert(content)
                self.assertEqual(self.observe(("delivery", "other")), ())

    def test_missing_database_is_not_created_and_corrupt_database_stays_unchanged(self):
        db = self.home / "state.db"
        db.unlink()
        self.assertEqual(self.observe(), ())
        self.assertFalse(db.exists())
        db.write_bytes(b"not a sqlite database")
        self.assertEqual(self.observe(), ())
        self.assertEqual(db.read_bytes(), b"not a sqlite database")

    def test_symlinked_database_does_not_prove_a_delivery(self):
        self.insert('{"items":[{"delivery_id":"delivery"}]}')
        self.assertEqual([row.delivery_id for row in self.observe()], ["delivery"])
        db = self.home / "state.db"
        target = self.home / "other.db"
        db.rename(target)
        db.symlink_to(target)
        self.assertEqual(self.observe(), ())


if __name__ == "__main__":
    unittest.main()
