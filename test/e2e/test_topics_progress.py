"""Topics and introduction contracts through two installed Hermes conversations and a private Core."""

import importlib
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from core_layout import core_fixtures, core_build_dir


@unittest.skipUnless(sys.platform == "darwin" and os.environ.get("MAYHEM_TEST_FIRST_NATIVE") == "1",
                     "requires installed Hermes and opt-in native Core fixtures")
class TopicsProgress(unittest.TestCase):
    def setUp(self):
        e2e = core_fixtures()
        with patch.object(sys, "path", [str(e2e), *sys.path]):
            six_hermes = importlib.import_module("six_hermes")
            six_lab = importlib.import_module("six_lab")
            grants = importlib.import_module("six_broker_grants").grants

        lab = self.lab = six_lab.Lab(109)
        self.addCleanup(lab.resources.close)

        def fixture_grants(case, alias, scope):
            result = grants(case, alias, scope)
            if alias == "H2":
                result[0]["invoke"].append({"tool": "mayhem_ops", "action": "sessions.update_introduction",
                                            "resource": {"kind": "session", "relation": "own_session"}})
            return result

        with patch.object(six_lab, "grants", fixture_grants), patch.dict(os.environ, {
            "MAYHEM_BIN_DIR": os.environ.get("MAYHEM_BIN_DIR", str(core_build_dir(e2e)))
        }):
            lab._broker()
        self.db = lab.db
        with patch.object(six_hermes, "ADAPTER", Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"):
            for alias in ("H1", "H2"):
                env = {"MAYHEM_MCP_URL": lab.url + "/mcp", "MAYHEM_WORKSPACE": lab.workspace,
                       "MAYHEM_PROFILE": lab.profile, "MAYHEM_INTRODUCTION": alias,
                       "MAYHEM_BEARER_TOKEN_FILE": str(lab.token_files[alias])}
                host = six_hermes.NativeHost("hermes", alias, lab.cwds[alias], lab.homes[alias], env)
                self.addCleanup(host.close)
                host.start()
                lab.hosts[alias] = host
        self.reader, self.publisher = lab.hosts["H1"], lab.hosts["H2"]

    def ok(self, actor, action, **args):
        result = actor.call(action, args)
        self.assertNotIn("code", result, action)
        return result

    def test_topics(self):
        topic = "lab/updates"
        peer = self.lab.direct("D1")
        own, other = [self.ok(actor, "topics.subscribe", topic=topic)["subscription_id"]
                      for actor in (self.reader, peer)]

        def publisher_subscriptions():
            return self.db.execute("SELECT subscription_key FROM subscriptions JOIN sessions ON sessions.id=ref_session_id "
                             "WHERE principal='six-H2' ORDER BY subscription_key").fetchall()

        def state(sub):
            return (self.db.execute("SELECT cursor_delivery_id, active FROM subscriptions WHERE subscription_key=?", (sub,)).fetchall(),
                    self.db.execute("SELECT delivery_key, stage, receipt_history FROM deliveries WHERE stream=? ORDER BY id",
                              ("subscription/" + sub,)).fetchall())

        self.assertEqual(publisher_subscriptions(), [])
        publications = []
        for i in range(2):
            pub = self.ok(self.publisher, "topics.publish", topic=topic, payload_type="json", payload={"index": i},
                          idempotency_key=f"topics-progress-{i}")
            self.assertEqual(pub["fanout_count"], 2)
            self.assertEqual(len({d["delivery_id"] for d in pub["deliveries"]}), 2)
            publications.append(pub)
        self.assertEqual(publisher_subscriptions(), [])
        peer_items = self.ok(peer, "topics.read", subscription_id=other)["items"]
        first = self.ok(self.reader, "topics.read", subscription_id=own, limit=1)
        self.assertTrue(first["has_more"])
        self.assertTrue(first["next_cursor"])
        self.assertEqual(len(first["items"]), 1)
        own_ids = [next(d["delivery_id"] for d in p["deliveries"] if d["delivery_id"] != item["delivery_id"])
                   for p, item in zip(publications, peer_items, strict=True)]
        before, peer_before = state(own), state(other)
        for sub, delivery in [(own, own_ids[1]), (other, peer_items[0]["delivery_id"]), (own, peer_items[0]["delivery_id"])]:
            self.assertEqual(self.reader.call("topics.ack", {"subscription_id": sub, "delivery_id": delivery,
                                                           "stage": "delivered"}), {"code": "invalid_evidence"})
            self.assertEqual((state(own), state(other)), (before, peer_before))
        last = self.ok(self.reader, "topics.read", subscription_id=own, limit=1, cursor=first["next_cursor"])
        self.assertFalse(last["has_more"])
        items = first["items"] + last["items"]
        self.assertEqual([item["delivery_id"] for item in items], own_ids)
        self.assertLess(items[0]["sequence"], items[1]["sequence"])
        for i, (item, peer_item, pub) in enumerate(zip(items, peer_items, publications, strict=True)):
            self.assertEqual({item["message_id"], peer_item["message_id"]}, {pub["message_id"]})
            self.assertEqual({item["delivery_id"], peer_item["delivery_id"]}, {d["delivery_id"] for d in pub["deliveries"]})
            self.assertEqual(item["payload"], {"index": i})
            ack = self.ok(self.reader, "topics.ack", subscription_id=own, delivery_id=item["delivery_id"], stage="delivered")
            self.assertEqual(ack["delivery_id"], item["delivery_id"])
        self.assertEqual(self.ok(self.reader, "topics.read", subscription_id=own)["items"], [])
        self.assertFalse(self.ok(self.reader, "topics.unsubscribe", subscription_id=own)["active"])
        self.assertEqual(state(other), peer_before)

    def test_introduction(self):
        def sessions():
            return {principal: (sid, intro) for principal, sid, intro in
                    self.db.execute("SELECT principal, session_key, introduction FROM sessions")}

        def history():
            return [tuple(row) for row in self.db.execute("SELECT principal, previous_introduction, h.introduction FROM session_introduction_history h "
                             "JOIN sessions s ON s.id=h.ref_session_id ORDER BY h.id")]

        before, prior_history = sessions(), history()
        sid, original = before["six-H2"]
        new = "Updated Topics fixture introduction"
        updated = self.ok(self.publisher, "sessions.update_introduction", introduction=new)
        listed = self.ok(self.reader, "list")["items"]
        self.assertEqual((updated["session_id"], updated["introduction"]), (sid, new))
        self.assertEqual([r["introduction"] for r in listed if r["session_id"] == sid], [new])
        self.assertEqual(sessions(), {**before, "six-H2": (sid, new)})
        self.assertEqual(history(), [*prior_history, ("six-H2", original, new)])
