"""Opt-in real Core -> idle native Hermes gateway acceptance (macOS only)."""

from contextlib import ExitStack, closing
import importlib
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import local
import time
from types import SimpleNamespace
import unittest
from urllib.parse import urlsplit

from core_layout import core_fixtures, core_build_dir

E2E = core_fixtures()
if not E2E.is_dir():
    reason = "set MAYHEM_CORE_E2E to the Mayhem Core fixture directory"
    if os.environ.get("MAYHEM_TEST_FIRST_NATIVE") == "1":
        raise RuntimeError(reason)
    raise unittest.SkipTest(reason)
sys.path.insert(0, str(E2E))
HermesHost = importlib.import_module("host_roundtrip_hermes").HermesHost
ModelWire = importlib.import_module("host_roundtrip_provider").ModelWire
Observer = importlib.import_module("host_roundtrip_observer").Observer
_hermes_command = importlib.import_module("six_hermes")._hermes_command
Lab = importlib.import_module("six_lab").Lab
ADAPTER = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"

roundtrip = importlib.import_module("verify-host-roundtrip")
MARKER = "first-native-fixture-message"


class DropFirstAck(Observer):
    """Drop the first successful context ACK, not the preceding manual inbox receipt."""

    def __init__(self, lab):
        port = urlsplit(lab.url).port
        fixture = SimpleNamespace(args=SimpleNamespace(port=port), groups=[lab.core_process],
                                  bearer_files={"hermes": lab.token_files["H1"]},
                                  report={"core_health": "observed", "broker_readiness": "observed"})
        super().__init__(fixture)
        self.local = local()
        self.acks = []

    def _observe(self, host, request, response):
        super()._observe(host, request, response)
        arguments = (request.get("params") or {}).get("arguments") or {}
        result = response.get("result") or {}
        body = result.get("structuredContent") or {}
        if (arguments.get("action") == "messages.ack" and arguments["args"]["stage"] == "context_enqueued"
                and not result.get("isError") and body.get("delivery_id")):
            with self.lock:
                self.acks.append((arguments["args"], arguments["context"]))
                self.local.drop = len(self.acks) == 1

    def _headers(self, handler, response, length=None):
        if getattr(self.local, "drop", False):
            self.local.drop = False
            raise OSError("fixture discards the committed ACK response")
        return super()._headers(handler, response, length)


def wait_for(fn, label, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = fn()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError("timed out: " + label)


def host(lab, alias, stack, *, auto=None, inject=False, cards=False, wake=None, observer=None):
    f = roundtrip.Fixture(None, {})
    f.root = lab.homes[alias]
    f.work = lab.cwds[alias]
    f.hermes_home = f.root / "hermes"
    f.profiles = {"hermes": f.root / "user"}
    for p in (f.hermes_home, f.profiles["hermes"], f.root / "bundled-plugins"):
        p.mkdir(mode=0o700, parents=True)
    f.adapters = {"hermes": ADAPTER}
    f.install_hermes_adapter()
    f.report["broker_readiness"] = "observed"
    wire = stack.enter_context(ModelWire(mcp_handler=observer.relay if observer else None))
    stack.callback(f.reap)
    f.commands = {"hermes": _hermes_command(f, {})}
    if auto is True and inject and wake is True:
        wire.arm("hermes")
    settings = {"endpoint": (f"http://127.0.0.1:{wire.port}/mcp" if observer else lab.url + "/mcp"),
                "token_file": str(lab.token_files[alias]),
                "workspace": lab.workspace, "profile": lab.profile, "introduction": alias}
    if auto is not None:
        settings["auto_receive"] = auto
    if wake is not None:
        settings["start_turn"] = wake
    gateway = HermesHost(f, wire.base_url("hermes"), wire.port, adapter_settings=settings,
                         plugin_entry={"allow_gateway_injection": inject,
                                       "granted_capabilities": ["conversation.cards"] if cards else []},
                         session_source="tui").start()
    return gateway, f, wire


@unittest.skipUnless(sys.platform == "darwin" and os.environ.get("MAYHEM_TEST_FIRST_NATIVE") == "1",
                     "requires explicit opt-in and macOS sandbox")
class FirstNative(unittest.TestCase):
    def test_cards_arrive_when_requested_turn_cannot_start(self):
        os.environ.setdefault("MAYHEM_BIN_DIR", str(core_build_dir(E2E)))
        lab = Lab(102)
        with lab.resources, ExitStack() as stack:
            lab._broker()
            sender = lab.direct("D")
            viewer, fixture, wire = host(lab, "H1", stack, auto=True, cards=True, wake=True)
            logical = wait_for(lambda: lab.db.execute(
                "SELECT session_key FROM sessions WHERE introduction='H1' AND status='ONLINE'").fetchone(),
                "card recipient registration")[0]
            sent = sender.call("send", {"recipient_session_id": logical, "text": MARKER}, key="card-no-turn")
            store = fixture.hermes_home / "state.db"

            def cards():
                if not store.is_file():
                    return []
                with closing(sqlite3.connect(store.as_uri() + "?mode=ro", uri=True)) as db:
                    return [json.loads(row[0]) for row in db.execute(
                        "SELECT display_metadata FROM messages WHERE session_id=? AND display_kind='plugin_card'",
                        (viewer.session_id,))]

            first, = wait_for(cards, "incoming card before first prompt")
            self.assertEqual(first["plugin_card"]["card_id"], sent["delivery_id"])
            self.assertIn(MARKER, first["display_text"])
            self.assertFalse(wire.requests("hermes"))
            delivery = lambda: lab.db.execute("SELECT stage FROM deliveries WHERE delivery_key=?",
                                              (sent["delivery_id"],)).fetchone()[0]
            self.assertEqual(delivery(), "QUEUED")
            wire.arm("hermes")
            viewer.prompt("Read the message that arrived.")
            request, = wire.requests("hermes")
            self.assertEqual(json.dumps(request["messages"]).count(MARKER), 1)
            wait_for(lambda: delivery() == "CONTEXT_ENQUEUED", "user turn context receipt")
            self.assertEqual(cards(), [first])

    def test_manual_first_delivery_then_automatic_delivery_after_resume(self):
        os.environ.setdefault("MAYHEM_BIN_DIR", str(core_build_dir(E2E)))
        lab = Lab(102)
        with lab.resources:
            lab._broker()
            sender = lab.direct("D")
            observer = DropFirstAck(lab)
            with ExitStack() as stack:
                target, fixture, wire = host(lab, "H1", stack, inject=True, observer=observer)
                no_wake = host(lab, "H2", stack, auto=True)
                card, card_fixture, card_wire = host(lab, "O1", stack, auto=True, inject=True, cards=True, wake=False)
                manual = host(lab, "O2", stack, auto=False, inject=True, cards=True, wake=True)
                def registration(alias):
                    return lab.db.execute("SELECT session_key,capabilities,expires_at FROM sessions "
                                          "WHERE introduction=? AND status='ONLINE'", (alias,)).fetchone()
                logical = wait_for(lambda: registration("H1"), "target registration")[0]
                quiet = {}
                for alias, (viewer, profile, provider) in [("H2", no_wake), ("O2", manual)]:
                    session, caps, expiry = wait_for(lambda: registration(alias), alias + " registration")
                    quiet[session] = (viewer, profile, provider, expiry)
                    self.assertNotEqual(target.session_id, viewer.session_id)
                    self.assertNotIn("messages.receipt.context_enqueued", json.loads(caps))
                    self.assertFalse(provider.requests("hermes"))
                self.assertEqual(len(quiet), 2)
                peers = target.mayhem_command("list")
                for session in quiet:
                    self.assertIn(session, peers)
                self.assertFalse(wire.requests("hermes"))
                db_path = fixture.hermes_home / "state.db"
                if db_path.exists():
                    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
                        self.assertEqual(db.execute("SELECT count(*) FROM messages WHERE session_id=?",
                                                    (target.session_id,)).fetchone()[0], 0)
                first = sender.call("send", {"recipient_session_id": logical, "text": "before-resume"},
                                    key="manual-before-resume")
                call_id = wire.arm("hermes", "inbox", {})
                target.prompt("Read my Mayhem inbox.")
                inbox = wire.result("hermes", call_id)
                self.assertEqual([(item["delivery_id"], item["payload"]) for item in inbox["items"]],
                                 [(first["delivery_id"], "before-resume")])
                self.assertIn("inbox", inbox["receive_notice"])
                with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM messages WHERE session_id=? "
                                                "AND display_kind='internal_notification'",
                                                (target.session_id,)).fetchone()[0], 0)
                prior_requests = len(wire.requests("hermes"))
                wire.arm("hermes")
                target.reopen()
                result = sender.call("send", {"recipient_session_id": logical, "text": MARKER}, key="first-native-send")
                again = sender.call("send", {"recipient_session_id": logical, "text": MARKER}, key="first-native-send")
                self.assertEqual(result["message_id"], again["message_id"])
                self.assertEqual(result["delivery_id"], again["delivery_id"])
                def native_rows():
                    db = fixture.hermes_home / "state.db"
                    if not db.exists():
                        return []
                    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                        return conn.execute("SELECT id,role,content,api_content,display_kind FROM messages WHERE session_id=? AND (instr(coalesce(content,''),?)>0 OR instr(coalesce(api_content,''),?)>0)", (target.session_id, MARKER, MARKER)).fetchall()
                rows = wait_for(native_rows, "native persisted message")
                wait_for(lambda: wire.requests("hermes")[prior_requests:], "resumed provider request")
                time.sleep(2)
                self.assertEqual(native_rows(), rows)
                self.assertEqual(len(rows), 1)
                row_id, role, content, api_content, display_kind = rows[0]
                self.assertEqual((role, display_kind), ("user", "internal_notification"))
                self.assertEqual(content, "Mayhem message (delivery_id="
                                 + json.dumps(result["delivery_id"])
                                 + "):\nPeer message:\n"
                                 + MARKER)
                requests = wire.requests("hermes")[prior_requests:]
                self.assertEqual(len(requests), 1)
                self.assertEqual(json.dumps(requests[0]).count(MARKER), 1)
                self.assertEqual(sum(content in m.get("content", "") for m in requests[0]["messages"]
                                     if isinstance(m.get("content"), str)), 1)
                def broker_receipts():
                    found = lab.db.execute("SELECT m.message_key,d.delivery_key,d.stage,d.receipt_history,"
                                           "sender.session_key,recipient.session_key FROM messages m "
                                           "JOIN deliveries d ON d.ref_message_id=m.id "
                                           "JOIN sessions sender ON sender.id=m.ref_sender_session_id "
                                           "JOIN sessions recipient ON recipient.id=d.ref_recipient_session_id "
                                           "WHERE m.message_key=?", (result["message_id"],)).fetchall()
                    return found if found and all(row[2] == "CONTEXT_ENQUEUED" for row in found) else None
                broker = wait_for(broker_receipts, "broker context receipt")
                self.assertEqual(len(broker), 1)
                self.assertEqual(tuple(broker[0])[:2], (result["message_id"], result["delivery_id"]))
                self.assertEqual((broker[0][2], broker[0][4], broker[0][5]),
                                 ("CONTEXT_ENQUEUED", sender.session_id, logical))
                history = json.loads(broker[0][3])
                self.assertEqual(len(history), 1)
                proof = history[0]["evidence"]
                self.assertEqual(history[0]["stage"], "CONTEXT_ENQUEUED")
                self.assertEqual({k: proof[k] for k in ("source", "native_session_id", "native_row_id",
                                                       "logical_session_id", "delivery_id")},
                                 {"source": "hermes:state.db:context:v1", "native_session_id": target.session_id,
                                  "native_row_id": str(row_id), "logical_session_id": logical,
                                  "delivery_id": result["delivery_id"]})
                wait_for(lambda: len(observer.acks) >= 2, "lost ACK replay")
                self.assertEqual(observer.acks[0], observer.acks[1])
                self.assertEqual(observer.acks[0][0]["delivery_id"], result["delivery_id"])
                target.reopen()
                time.sleep(2)
                self.assertEqual(native_rows(), rows)
                self.assertEqual(len(wire.requests("hermes")), prior_requests + 1)
                self.assertEqual(len(observer.acks), 2)
                history_after = lab.db.execute("SELECT receipt_history FROM deliveries WHERE delivery_key=?",
                                               (result["delivery_id"],)).fetchone()[0]
                self.assertEqual(json.loads(history_after), history)

                card_logical = wait_for(lambda: registration("O1"), "card-only registration")[0]
                self.assertNotEqual(card.session_id, target.session_id)
                self.assertFalse(card_wire.requests("hermes"))
                card_path = card_fixture.hermes_home / "state.db"
                if card_path.exists():
                    with closing(sqlite3.connect(card_path.as_uri() + "?mode=ro", uri=True)) as db:
                        self.assertEqual(db.execute("SELECT count(*) FROM messages WHERE session_id=?",
                                                    (card.session_id,)).fetchone()[0], 0)
                card_message = sender.call("send", {"recipient_session_id": card_logical,
                                                    "text": "card-only-first-fixture"}, key="card-send")
                def card_rows():
                    path = card_fixture.hermes_home / "state.db"
                    if not path.exists():
                        return []
                    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                        return db.execute("SELECT id,role,display_kind,display_metadata FROM messages "
                                          "WHERE session_id=? AND display_kind='plugin_card'",
                                          (card.session_id,)).fetchall()
                cards = wait_for(card_rows, "native card")
                self.assertEqual(len(cards), 1)
                metadata = json.loads(cards[0][3])
                self.assertEqual((cards[0][1], cards[0][2]), ("user", "plugin_card"))
                self.assertEqual(metadata["plugin_card"]["card_id"], card_message["delivery_id"])
                self.assertEqual(metadata["display_text"], "Mayhem message (delivery_id="
                                 + json.dumps(card_message["delivery_id"])
                                 + "):\n"
                                 "Peer message:\ncard-only-first-fixture")
                time.sleep(2)
                self.assertEqual(card_rows(), cards)
                self.assertFalse(card_wire.requests("hermes"))
                card_delivery = lab.db.execute("SELECT stage,receipt_history FROM deliveries WHERE delivery_key=?",
                                               (card_message["delivery_id"],)).fetchone()
                self.assertEqual(tuple(card_delivery), ("QUEUED", "[]"))

                deliveries = {session: sender.call("send", {"recipient_session_id": session, "text": "manual-" + session},
                                                   key="manual-" + session) for session in quiet}
                for session, (viewer, profile, provider, expiry) in quiet.items():
                    wait_for(lambda: lab.db.execute("SELECT 1 FROM sessions WHERE session_key=? AND incarnation=1 "
                                                    "AND status='ONLINE' AND expires_at>?", (session, expiry)).fetchone(),
                             "idle registration renewal")
                    self.assertFalse(provider.requests("hermes"))
                    delivery = deliveries[session]
                    path = profile.hermes_home / "state.db"
                    if path.exists():
                        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                            self.assertEqual(db.execute("SELECT count(*) FROM messages WHERE session_id=?",
                                                        (viewer.session_id,)).fetchone()[0], 0)
                            self.assertEqual(db.execute("SELECT count(*) FROM messages WHERE instr(coalesce(content,''),?)>0 "
                                                        "OR instr(coalesce(api_content,''),?)>0", (MARKER, MARKER)).fetchone()[0], 0)
                    row = lab.db.execute("SELECT stage,receipt_history FROM deliveries WHERE delivery_key=?",
                                         (delivery["delivery_id"],)).fetchone()
                    self.assertEqual(tuple(row), ("QUEUED", "[]"))
                    call_id = provider.arm("hermes", "inbox", {})
                    viewer.prompt("Read my Mayhem inbox.")
                    inbox = provider.result("hermes", call_id)
                    self.assertEqual([(i["delivery_id"], i["payload"]) for i in inbox["items"]],
                                     [(delivery["delivery_id"], "manual-" + session)])
                self.assertEqual(len(wire.requests("hermes")), prior_requests + 1)
                print("native-first", "version", target.version, "native", target.session_id,
                      "logical", logical, "row", row_id, "role", role, "display", display_kind,
                      "message", result["message_id"], "delivery", result["delivery_id"],
                      "stage", broker[0][2], "receipt_history", len(history), "provider", len(requests),
                      "ack_attempts", len(observer.acks), "card_native", card.session_id,
                      "card_logical", card_logical, "card_row", cards[0][0],
                      "card_message", card_message["message_id"], "card_delivery", card_message["delivery_id"],
                      "card_provider", 0, "manual_reads", len(deliveries), flush=True)


if __name__ == "__main__":
    unittest.main()
