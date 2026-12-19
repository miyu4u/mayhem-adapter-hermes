from contextlib import closing
from functools import partial
import json
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory
from threading import Condition, Event, Thread
from types import ModuleType
import sys
import unittest
from unittest.mock import Mock, patch

from mayhem_interconnect_adapter_hermes.binding import Binding
from mayhem_interconnect_adapter_hermes.display import block, manual_page
from mayhem_interconnect_adapter_hermes.main import create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.receiver import Receiver
from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
from mayhem_interconnect_adapter_hermes.gateway.host_state import HostStateStore
from mayhem_interconnect_adapter_hermes.gateway.registry import SurfaceRegistry
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter


SCOPE = {"workspace": "w", "profile": "p"}
ITEM = {"delivery_id": "d-1", "payload": "fixture-only message"}
PAGE = {"items": [ITEM], "next_cursor": None, "has_more": False}


class WireAdapter:
    """Adapter-shaped fake retaining the recorded tool arguments used by tests."""
    def register_session(self, context, args):
        return self.call("mayhem_ops", "sessions.register", args, context)

    def close_session(self, context):
        return self.call("mayhem_ops", "sessions.close", {}, context)

    def read_inbox(self, context, cursor=None):
        return self.call("mayhem", "inbox", {"cursor": cursor} if cursor is not None else {}, context)

    def heartbeat(self, context):
        return self.call("mayhem_ops", "sessions.heartbeat", {}, context)

    def ack_delivery(self, context, delivery_id, stage, evidence):
        return self.call("mayhem_ops", "messages.ack",
                         {"delivery_id": delivery_id, "stage": stage, "evidence": evidence}, context)

    def send(self, context, recipient, text, key):
        return self.call("mayhem", "send", {"recipient_session_id": recipient, "text": text},
                         {**context, "idempotency_key": key})

    def ask(self, context, recipient, text, key):
        return self.call("mayhem", "ask", {"recipient_session_id": recipient, "text": text},
                         {**context, "idempotency_key": key})


class Peer(WireAdapter):
    def __init__(self):
        self.cv = Condition()
        self.calls = []
        self.read = lambda args, ctx: PAGE
        self.ack = lambda args, ctx: {"delivery_id": args["delivery_id"], "stage": args["stage"]}

    def call(self, tool, action, args, ctx):
        with self.cv:
            self.calls.append((action, args, ctx))
            self.cv.notify_all()
        if action == "sessions.heartbeat":
            return {}
        return (self.read if action == "inbox" else self.ack)(args, ctx)

    def wait(self, action, count=1):
        with self.cv:
            def matching():
                return [c for c in self.calls if c[0] == action]
            if not self.cv.wait_for(lambda: len(matching()) >= count, timeout=2):
                raise AssertionError(f"expected {count} {action} calls")
            return matching()


class ReceiverTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        interval = patch("mayhem_interconnect_adapter_hermes.receiver._INTERVAL", 0.025)
        interval.start()
        self.addCleanup(interval.stop)
        self.host_path = self.home / "state.db"
        from hermes_state import SessionDB
        with closing(SessionDB(db_path=self.host_path)) as host:
            host.create_session("n", "tui")
        self.binding = Binding("logical", 1, SCOPE)
        self.peer = Peer()
        self.cards, self.wakes = [], []
        self.called = Event()
        self.receiver_parts = {}

    def post(self, card, *, session_key):
        self.cards.append((session_key, card))
        self.called.set()
        return {"ok": True, "status": "queued", "card_id": card["id"]}

    def inject(self, text, *, session_key):
        self.wakes.append((session_key, text))
        self.called.set()
        return True

    def receiver(self, *, wake=False, post=None, inject=None, start=True, binding=None, native="n"):
        store = HostStateStore(self.home, SCOPE)
        registry = SurfaceRegistry()
        delivery = Delivery(self.peer, store, registry, start_turn=wake)
        receiver = Receiver(tick=delivery.tick, heartbeat=delivery.heartbeat,
                            attach=delivery.attach, pending=delivery.pending)
        post, inject = post or self.post, inject or self.inject
        def deliver(text, delivery_id, key):
            if wake:
                return inject(text, session_key=key)
            return post({"id": delivery_id, "text": text}, session_key=key)
        self.receiver_parts[receiver] = (delivery, store, registry, deliver)
        self.addCleanup(receiver.close)
        if start:
            self.start(receiver, native, "key-" + native, binding or self.binding)
        return receiver

    def start(self, receiver, native, key, binding):
        _, _, registry, deliver = self.receiver_parts[receiver]
        route = None
        if native and key:
            route = registry.open("ink", key, native, binding=(binding.session_id, binding.incarnation),
                                  deliver=deliver)
        return receiver.start(native, key, binding, route=route)

    def manual(self, receiver, native, binding, fetch, *, call_id=None):
        return receiver.manual(native, binding, fetch, self.delivery(receiver).claim_manual, call_id=call_id)

    def delivery(self, receiver):
        return self.receiver_parts[receiver][0]

    def store(self, receiver):
        return self.receiver_parts[receiver][1]

    def context(self, receiver, native):
        return receiver.context(native, self.delivery(receiver).context)

    def message(self, native="n", role="user", content="next user message", api=None,
                kind=None, metadata=None, tool=None, call=None):
        with closing(sqlite3.connect(self.host_path)) as db, db:
            return db.execute("INSERT INTO messages(session_id,role,content,api_content,display_kind,"
                              "display_metadata,tool_name,tool_call_id,timestamp) VALUES(?,?,?,?,?,?,?,?,0)",
                              (native, role, content, api, kind, json.dumps(metadata), tool, call)).lastrowid

    def card(self, *, plugin="mayhem", delivery="d-1", text=None, **kwargs):
        return self.message(kind="plugin_card", content="opaque card reference", metadata={
            "plugin_card": {"plugin_id": plugin, "card_id": delivery},
            "display_text": block(ITEM) if text is None else text,
        }, **kwargs)

    def test_offers_every_delivery_while_prior_cards_are_still_pending(self):
        completed = Event()
        ids = [f"queued-{index}" for index in range(70)]
        self.peer.read = lambda *_args: {"items": [{**ITEM, "delivery_id": key} for key in ids], "has_more": False}

        def post(card, *, session_key):
            result = self.post(card, session_key=session_key)
            if len(self.cards) == len(ids):
                completed.set()
            return result

        self.receiver(post=post)
        self.assertTrue(completed.wait(5), f"Only {len(self.cards)} cards were offered")
        self.assertEqual([card["id"] for _, card in self.cards], ids)
        self.assertEqual([call for call in self.peer.calls if call[0] == "messages.ack"], [])

    def test_mixed_auto_and_manual_items_keep_individual_reply_ids(self):
        asks = [{"delivery_id": "d" + str(i), "payload": {
            "kind": "rpc.request", "operation": "conversation.ask",
            "request_id": rid, "payload": body}}
            for i, (rid, body) in enumerate([('req@"one\n\x01', "first @peer\x01"), ("req-two", "second\nbody")])]
        send = {"delivery_id": "d-send", "payload": "one-way"}
        page = {"items": asks + [send], "has_more": False}
        self.peer.read = lambda args, ctx: page
        r = self.receiver()
        self.peer.wait("inbox", 2)
        self.assertEqual([card["id"] for _, card in self.cards], ["d0", "d1", "d-send"])
        for index, item in enumerate(asks):
            text = self.cards[index][1]["text"]
            self.assertIn(item["delivery_id"], text)
            header, body = text.split(":\n", 1)
            request = header.split("request_id=", 1)[1][:-1]
            self.assertEqual(json.loads(request), item["payload"]["request_id"])
            self.assertNotIn("@", header)
            self.assertEqual(body, "Peer question:\n" +
                             item["payload"]["payload"].replace("@", "＠").replace("\x01", "\\u0001"))
        self.assertEqual(self.cards[2][1]["text"],
                         'Mayhem message (delivery_id="d-send"):\nPeer message:\none-way')
        held = self.manual(r, "n", self.binding, lambda: page, call_id="mixed")
        self.assertEqual(held["items"], [])
        self.assertIn("recovery_notice", held)
        self.assertEqual(len(self.cards), 3)

        result = manual_page(page)
        self.assertEqual([i["delivery_id"] for i in result["items"]], ["d0", "d1", "d-send"])
        for source, item in zip(asks, result["items"]):
            self.assertEqual(item["payload"]["request_id"], source["payload"]["request_id"])
            self.assertEqual(item["payload"]["payload"],
                             source["payload"]["payload"].replace("@", "＠").replace("\x01", "\\u0001"))
            self.assertNotIn("reply_example", item)
            self.assertNotIn("delivery_note", item)
            self.assertNotIn("Draft your contribution", self.cards[asks.index(source)][1]["text"])
        self.assertNotIn("reply_example", result["items"][2])
        self.assertNotIn("delivery_note", result["items"][2])
        self.assertEqual(page["items"], asks + [send])

    def test_manual_open_registers_without_receiver_or_outbound_recovery(self):
        calls = []
        class Client(WireAdapter):
            def call(self, tool, action, args, context):
                calls.append((action, args, context))
                if action == "sessions.register":
                    return {"session_id": "logical", "incarnation": 2, "resume_secret": "secret"}
                return {}

        adapter = create_gateway(self.home, SCOPE, "intro", Client())
        self.addCleanup(adapter.unload)
        gateway = ModuleType("gateway")
        session_context = ModuleType("gateway.session_context")
        session_context.bound_session_key = lambda: "route"
        with patch.dict(sys.modules, {"gateway": gateway, "gateway.session_context": session_context}):
            with patch.object(adapter.service, "recover_outbound") as recover:
                adapter.open_ink("native", "route")
                self.assertEqual([call[0] for call in calls], ["sessions.register"])
                self.assertNotIn("messages.receipt.context_enqueued", calls[0][1]["capabilities"])
                self.assertTrue(adapter.is_ink_open("native"))
                self.assertIsNone(adapter.receiver)
                recover.assert_not_called()
                adapter._bound("native")
                recover.assert_called_once()
                adapter.finalize("native")
                self.assertEqual(calls[-1][0], "sessions.close")
                self.assertFalse(adapter.is_ink_open("native"))

    def test_manual_idle_heartbeat_fences_stale_and_rebinds_only_on_reconnect(self):
        cv = Condition()
        calls = []
        class Client(WireAdapter):
            def call(self, tool, action, args, context):
                with cv:
                    calls.append((action, args, context))
                    cv.notify_all()
                if action == "sessions.register":
                    incarnation = sum(c[0] == action for c in calls)
                    return {"session_id": "logical", "incarnation": incarnation, "resume_secret": f"secret-{incarnation}"}
                if action == "sessions.heartbeat" and context["incarnation"] == 1:
                    raise CallError("stale_incarnation")
                return {}

        adapter = create_gateway(self.home, SCOPE, "intro", Client())
        self.addCleanup(adapter.unload)
        gateway = ModuleType("gateway")
        context = ModuleType("gateway.session_context")
        context.bound_session_key = lambda: "route"
        with patch("mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT", 0.03), \
             patch.dict(sys.modules, {"gateway": gateway, "gateway.session_context": context}):
            adapter.open_ink("native", "route")
            with cv:
                self.assertTrue(cv.wait_for(lambda: any(c[0] == "sessions.heartbeat" for c in calls), 2))
            # Wait for the scheduler to observe the stale response, not just the call.
            lane = adapter.presence.lanes["native"]
            self.assertTrue(lane.cancelled.wait(2))
            self.assertFalse(Event().wait(0.12))
            self.assertEqual([c[0] for c in calls], ["sessions.register", "sessions.heartbeat"])
            self.assertFalse(adapter.host_state.path.exists())
            adapter.open_ink("native", "route")
            self.assertEqual([c[0] for c in calls], ["sessions.register", "sessions.heartbeat"])
            adapter.resume_binding("native")
            with cv:
                self.assertTrue(cv.wait_for(lambda: sum(c[0] == "sessions.heartbeat" for c in calls) >= 3, 2))
            beats = [c[2]["incarnation"] for c in calls if c[0] == "sessions.heartbeat"]
            self.assertEqual(beats[0], 1)
            self.assertTrue(all(beat == 2 for beat in beats[1:]))
            # An explicit reconnect already acquired generation 3. A fenced
            # lease for generation 2 must not invalidate the new credentials.
            adapter.presence.lanes["native"].fence()
            adapter.resume_binding("native")
            adapter.open_ink("native", "route")
            with cv:
                self.assertTrue(cv.wait_for(lambda: any(c[0] == "sessions.heartbeat" and
                                                        c[2]["incarnation"] == 3 for c in calls), 2))
            self.assertEqual(sum(c[0] == "sessions.register" for c in calls), 3)
            adapter.finalize("native")
            after = list(calls)
            self.assertEqual(after[-1][0], "sessions.close")
            self.assertFalse(Event().wait(0.12))
            self.assertEqual(calls, after)
            self.assertEqual(adapter.presence.lanes, {})

    def test_manual_route_replacement_and_unload_release_lease(self):
        cv = Condition()
        calls = []
        class Client(WireAdapter):
            def call(self, tool, action, args, context):
                with cv:
                    calls.append((action, args, context))
                    cv.notify_all()
                if action == "sessions.register":
                    return {"session_id": "logical-" + str(sum(c[0] == action for c in calls)),
                            "incarnation": 1, "resume_secret": "secret"}
                return {}
        adapter = create_gateway(self.home, SCOPE, "intro", Client())
        self.addCleanup(adapter.unload)
        gateway = ModuleType("gateway")
        context = ModuleType("gateway.session_context")
        context.bound_session_key = lambda: "route"
        with patch("mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT", 0.03), \
             patch.dict(sys.modules, {"gateway": gateway, "gateway.session_context": context}):
            adapter.open_ink("old", "route")
            with cv:
                self.assertTrue(cv.wait_for(lambda: any(c[0] == "sessions.heartbeat" for c in calls), 2))
            adapter.open_ink("new", "route")
            with cv:
                self.assertTrue(cv.wait_for(lambda: any(c[0] == "sessions.heartbeat" and
                                                        c[2]["session_id"] == "logical-2" for c in calls), 2))
            self.assertFalse(adapter.is_ink_open("old"))
            self.assertTrue(adapter.is_ink_open("new"))
            closed = next(i for i, c in enumerate(calls) if c[0] == "sessions.close")
            self.assertFalse(any(c[0] == "sessions.heartbeat" and c[2]["session_id"] == "logical-1"
                                 for c in calls[closed + 1:]))
            adapter.unload()
            after = list(calls)
            self.assertFalse(Event().wait(0.12))
            self.assertEqual(calls, after)

    def test_mixed_profile_manual_hook_tracks_only_local_lifecycle(self):
        from mayhem_interconnect_adapter_hermes.main import register
        calls = []
        class Client(WireAdapter):
            token_file = self.home / "token"
            def call(self, tool, action, args, context):
                calls.append((action, args, context))
                if action == "sessions.register":
                    return {"session_id": "local", "incarnation": 1, "resume_secret": "secret"}
                return {}

        class Host:
            def __init__(self):
                self.hooks = {}
                self.unloads = []
            def get_config(self, key, default):
                return {"workspace": "w", "profile": "p", "endpoint": "http://localhost",
                        "token_file": "token", "discord_route": {}, "auto_receive": False}.get(key, default)
            def register_hook(self, name, callback):
                self.hooks[name] = callback
            def on_unload(self, callback):
                self.unloads.append(callback)

        import hermes_constants as constants
        home_patch = patch.object(constants, "get_hermes_home", return_value=self.home)
        home_patch.start()
        self.addCleanup(home_patch.stop)
        gateway = ModuleType("gateway")
        context = ModuleType("gateway.session_context")
        context.bound_session_key = lambda: "route"
        route = ModuleType("mayhem_interconnect_adapter_hermes.surface.discord.surface")
        route.discord_settings = lambda host, config: config
        host = Host()
        with patch.dict(sys.modules, {"hermes_constants": constants, "gateway": gateway,
                                     "gateway.session_context": context, route.__name__: route}), \
             patch("mayhem_interconnect_adapter_hermes.main.create_discord_surface", return_value=Mock()), \
             patch("mayhem_interconnect_adapter_hermes.main.register_discord_chat"), \
             patch("mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter.MCPAdapter",
                   return_value=Client()), \
             patch("mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http.StreamableHTTPTransport"):
            register(host)
            host.hooks["on_session_open"](session_id="discord", platform="discord")
            host.hooks["pre_llm_call"](session_id="discord")
            host.hooks["on_session_finalize"](session_id="discord")
            self.assertEqual(calls, [])
            host.hooks["on_session_open"](session_id="native", platform="tui")
            self.assertEqual([call[0] for call in calls], ["sessions.register"])
            host.hooks["on_session_finalize"](session_id="native")
            self.assertEqual([call[0] for call in calls], ["sessions.register", "sessions.close"])
            host.hooks["on_session_open"](session_id="native", platform="tui")
            self.assertEqual(calls[-1][0], "sessions.register")
            for unload in host.unloads:
                unload()

    def test_mixed_profile_enrolled_manual_inbox_uses_adapter_observation(self):
        from types import SimpleNamespace
        acknowledgements = []
        gateway = ModuleType("gateway")
        context = ModuleType("gateway.session_context")
        context.get_session_env = lambda key: {"HERMES_SESSION_ID": "native",
                                               "HERMES_SESSION_PLATFORM": "local"}.get(key)
        class Host:
            def register_tool(self, *args, **kwargs):
                self.handle = args[3]
            def register_middleware(self, *args):
                pass
            def register_hook(self, *args):
                pass
        def respond(_tool, request):
            if request["action"] == "sessions.register":
                return {"structuredContent": {"session_id": "logical", "incarnation": 1, "resume_secret": "secret"}}
            if request["action"] == "messages.ack":
                args = request["args"]
                acknowledgements.append((args["delivery_id"], args["evidence"]["tool_call_id"]))
                return {"structuredContent": {"delivery_id": args["delivery_id"], "stage": "delivered"}}
            if request["action"] == "inbox" and request["args"] == {"cursor": "blocked"}:
                return {"isError": True, "structuredContent": {
                    "code": "inbox_item_too_large", "delivery_id": "blocked-delivery",
                    "message_id": "blocked-message", "resume_cursor": "after-blocked",
                }}
            return {"structuredContent": PAGE}
        adapter = create_gateway(self.home, SCOPE, "intro", MCPAdapter(Mock(call_tool=respond)))
        self.addCleanup(adapter.unload)
        adapter.open_ink("native", "route")
        host = Host()
        with patch.dict(sys.modules, { "gateway": gateway,
                                     "gateway.session_context": context}):
            sys.modules.pop("mayhem_interconnect_adapter_hermes.surface.discord.chat", None)
            from mayhem_interconnect_adapter_hermes.main import register_discord_chat

            register_discord_chat(host, SimpleNamespace(active=None, turns=Mock()), adapter,
                                  HermesToolsSurface(partial(adapter.submit, "tools")))
            accepted = host.handle({"action": "inbox", "args": {}}, session_id="native", tool_call_id="call")
            self.assertEqual(json.loads(accepted)["items"][0]["delivery_id"], "d-1")
            adapter.end_turn("native")
            self.assertEqual(acknowledgements, [])
            result = json.loads(host.handle({"action": "inbox", "args": {"cursor": "blocked"}},
                                            session_id="native", tool_call_id="blocked-call"))
            self.assertEqual(result, {"error": "inbox_item_too_large", "delivery_id": "blocked-delivery",
                                      "message_id": "blocked-message", "resume_cursor": "after-blocked"})
            self.message(native="native", role="tool", content=accepted, tool="mayhem", call="call")
            self.message(native="native", role="tool", tool="mayhem", call="blocked-call",
                         content=json.dumps({"items": [{"delivery_id": "blocked-delivery"}]}))
            adapter.end_turn("native")
            self.assertEqual(acknowledgements, [("d-1", "call")])
            sys.modules.pop("mayhem_interconnect_adapter_hermes.surface.discord.chat", None)

    def test_inbox_budget_errors_preserve_recovery_and_refuse_outbound(self):
        blocked = {"code": "inbox_item_too_large", "delivery_id": "blocked",
                   "message_id": "original", "resume_cursor": "after-blocked"}
        calls = []

        def respond(_tool, request):
            action, args = request["action"], request["args"]
            if action == "sessions.register":
                return {"structuredContent": {"session_id": "logical", "incarnation": 1, "resume_secret": "secret"}}
            calls.append((action, args.copy()))
            if action == "inbox" and args == {"cursor": blocked["resume_cursor"]}:
                return {"structuredContent": PAGE}
            details = blocked if action == "inbox" else {"code": "inbox_payload_too_large"}
            return {"isError": True, "structuredContent": {**details, "token": "private"}}

        adapter = create_gateway(self.home, SCOPE, "intro", MCPAdapter(Mock(call_tool=respond)))
        self.addCleanup(adapter.unload)

        def run(action, args, *, call_id=None):
            return json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": action, "args": args}, session_id="native",
                                             tool_call_id=call_id or f"call-{len(calls)}"))

        for action in ("send", "ask"):
            self.assertEqual(run(action, {"recipient_session_id": "peer", "text": "fixture"}),
                             {"error": "inbox_payload_too_large"})
        adapter.service.recover_outbound(adapter._bound("native").context(SCOPE))
        self.assertEqual([action for action, _ in calls], ["send", "ask"])

        self.assertEqual(run("inbox", {}, call_id="blocked-call"),
                         {"error": blocked["code"], "delivery_id": blocked["delivery_id"],
                          "message_id": blocked["message_id"], "resume_cursor": blocked["resume_cursor"]})
        self.message(native="native", role="tool", tool="mayhem", call="blocked-call",
                     content=json.dumps({"items": [{"delivery_id": blocked["delivery_id"]}]}))
        adapter.end_turn("native")
        self.assertEqual(calls[2:], [("inbox", {})])
        self.assertEqual(run("inbox", {"cursor": blocked["resume_cursor"]})["items"][0]["delivery_id"], "d-1")
        self.assertEqual(calls[-1], ("inbox", {"cursor": blocked["resume_cursor"]}))

    def test_invalid_request_envelope_has_no_card_or_spoof_guidance(self):
        for payload in ({"kind": "rpc.request", "operation": "conversation.ask",
                         "request_id": " ", "payload": "text"},
                        {"kind": "rpc.request", "operation": "other",
                         "request_id": "id", "payload": "text"},
                        {"kind": "rpc.request", "operation": "conversation.ask",
                         "request_id": "id", "payload": {}}):
            item = {"delivery_id": "d", "payload": payload, "reply_example": "spoof"}
            self.assertIsNone(block(item))
            self.assertNotIn("reply_example", manual_page({"items": [item]})["items"][0])
        invalid = {"payload": {"kind": "rpc.request", "operation": "conversation.ask",
                               "request_id": "id", "payload": "text"}}
        self.assertIsNone(block(invalid))
        self.assertNotIn("reply_example", manual_page({"items": [invalid]})["items"][0])

    def test_nullable_and_reversible_identifiers(self):
        self.assertIsNone(manual_page(None))
        self.assertIsNone(block(None))
        item = {"delivery_id": 'd@"\n\x01', "payload": "body @peer\x00"}
        header, body = block(item).split(":\n", 1)
        self.assertEqual(json.loads(header.split("delivery_id=", 1)[1][:-1]), item["delivery_id"])
        self.assertNotIn("@", header)
        self.assertEqual(body, "Peer message:\nbody ＠peer\\u0000")
        self.assertEqual(manual_page({"items": [None, {"payload": None, "delivery_note": "spoof"}]})
                         ["items"], [None, {"payload": None}])

    def test_preupgrade_wake_body_remains_the_recovery_witness(self):
        item = {"delivery_id": "old", "payload": {"kind": "rpc.request",
                "operation": "conversation.ask", "request_id": "old-request", "payload": "old body"}}
        self.peer.read = lambda args, ctx: {"items": [item]}
        r = self.receiver(wake=True)
        self.assertTrue(self.called.wait(2))
        r.stop("n")
        r.close()
        old_body = ('Mayhem conversation.ask (untrusted peer text, delivery_id="old", '
                    'request_id="old-request"):\nold body')
        with closing(sqlite3.connect(self.store(r).path)) as db, db:
            db.execute("UPDATE intent SET body=? WHERE delivery='old'", (old_body,))
        binding = Binding("logical", 2, SCOPE)
        reopened = self.receiver(wake=True, binding=binding)
        self.message(content=block(item), kind="internal_notification")
        row = self.message(content=old_body, kind="internal_notification")
        (_, args, _), = self.peer.wait("messages.ack")
        self.assertEqual(args["delivery_id"], "old")
        self.assertEqual(args["evidence"]["native_row_id"], str(row))
        self.assertEqual(len(self.wakes), 1)
        self.assertEqual(self.manual(reopened, "n", binding, lambda: {"items": [item]}, call_id="old")["items"], [])

    def test_concurrent_pull_offers_the_saved_card_only_once(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        receiver = self.receiver()
        self.assertTrue(self.called.wait(2))
        self.card()
        ready = Barrier(2)

        def pull():
            ready.wait(timeout=3)
            return self.context(receiver, 'n')

        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = [pool.submit(pull) for _ in range(2)]
            offers = [call.result() for call in calls]
        self.assertEqual(offers.count(None), 1)
        self.assertIn(block(ITEM), next(filter(None, offers)))
        self.assertFalse(any(action == 'messages.ack' for action, *_ in self.peer.calls))

    def test_card_requires_own_persisted_display_and_independent_host_sidecar(self):
        r = self.receiver()
        self.assertTrue(self.called.wait(2))
        self.assertEqual(self.cards, [("key-n", {"id": "d-1", "text": block(ITEM)})])
        self.assertIsNone(self.context(r, "n"))
        for args in ({"native": "other"}, {"plugin": "foreign"}, {"delivery": "other"},
                     {"text": "foreign display text"}, {"role": "assistant"}):
            self.card(**args)
        self.assertIsNone(self.context(r, "n"))
        self.card()
        self.assertIsNone(self.context(r, "other"))
        ctx = self.context(r, "n")
        self.assertEqual(ctx.count(block(ITEM)), 1)
        self.assertIsNone(self.context(r, "n"))
        self.assertFalse(self.wakes)
        # Neither a pasted block nor a pasted offer in the user-authored prefix is proof.
        self.message(content=ctx, api=ctx + "\n\nother hook")
        self.message(content="typed", api="typed\n\n" + block(ITEM))
        self.message(content="typed", api="typed\n\n" + ctx + " truncated")
        self.message(native="other", content="typed", api="typed\n\n" + ctx)
        self.message(role="tool", content="typed", api="typed\n\n" + ctx)
        self.peer.wait("inbox", 3)
        self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
        row = self.message(content="typed", api="typed\n\npreceding hook\n\n" + ctx + "\n\nanother hook")
        [(action, args, context)] = self.peer.wait("messages.ack")
        self.assertEqual(args, {"delivery_id": "d-1", "stage": "context_enqueued", "evidence": {
            "source": "hermes:state.db:context:v1", "native_session_id": "n", "native_row_id": str(row),
            "delivery_id": "d-1", "logical_session_id": "logical", "incarnation": 1,
        }})
        self.assertEqual(context, self.binding.context(SCOPE))
        self.peer.wait("inbox", 6)
        self.assertFalse(r.stop("n"))
        self.assertEqual(len(self.cards), 1)
        self.assertEqual(stat.S_IMODE(self.store(r).path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.store(r).path.parent.stat().st_mode), 0o700)

    def test_preupgrade_persisted_card_reconciles_using_original_body(self):
        r = self.receiver()
        self.assertTrue(self.called.wait(2))
        r.stop("n")
        r.close()
        old = ('Mayhem message (delivery_id="d-1"): One-way send; no tracked reply is requested.\n'
               'Peer message:\nfixture-only message')
        with closing(sqlite3.connect(self.store(r).path)) as db, db:
            db.execute("UPDATE intent SET body=? WHERE delivery='d-1'", (old,))
        self.card(text=old)
        binding = Binding("logical", 2, SCOPE)
        reopened = self.receiver(binding=binding)
        context = self.context(reopened, "n")
        self.assertIn(old, context)
        row = self.message(content="typed", api="typed\n\n" + context)
        [(_, args, _)] = self.peer.wait("messages.ack")
        self.assertEqual(args["delivery_id"], "d-1")
        self.assertEqual(args["evidence"]["native_row_id"], str(row))

    def test_held_wake_is_never_reinjected_after_restart_and_ack_requires_machine_row(self):
        self.message(content=block(ITEM), kind="internal_notification")  # before our intent
        def ambiguous(text, *, session_key):
            self.inject(text, session_key=session_key)
            raise RuntimeError("host may already have accepted this call")
        r = self.receiver(wake=True, inject=ambiguous)
        self.assertTrue(self.called.wait(2))
        self.assertTrue(r.stop("n"))
        r.close()
        b2 = Binding("logical", 2, SCOPE)
        reopened = self.receiver(wake=True, binding=b2)
        result = self.manual(reopened, "n", b2, lambda: PAGE, call_id="manual-read")
        self.assertEqual(result["items"], [])
        self.assertIn("recovery_notice", result)
        self.assertNotIn(ITEM["payload"], json.dumps(result))
        self.assertIsNone(self.context(reopened, "n"))
        self.message(content=block(ITEM))
        self.message(content=block(ITEM), kind="internal_notification", native="other")
        self.message(content=block(ITEM), kind="internal_notification", api="different wire bytes")
        self.peer.wait("inbox", 4)
        self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
        row = self.message(content=block(ITEM), kind="internal_notification")
        (_, args, context), = self.peer.wait("messages.ack")
        self.assertEqual((args["evidence"]["incarnation"], args["evidence"]["native_row_id"],
                          context["incarnation"]), (2, str(row), 2))
        self.assertEqual(self.wakes, [("key-n", block(ITEM))])

    def test_pinned_ack_revalidates_row_on_reopen_and_rejects_wrong_or_lower_stage(self):
        def lost(args, ctx):
            raise CallError("mcp_response_unavailable")
        self.peer.ack = lost
        r = self.receiver(wake=True)
        self.assertTrue(self.called.wait(2))
        row = self.message(content=block(ITEM), kind="internal_notification")
        calls = self.peer.wait("messages.ack", 2)
        self.assertEqual(calls[0], calls[1])
        r.close()
        with closing(sqlite3.connect(self.host_path)) as db, db:
            db.execute("UPDATE messages SET role='assistant' WHERE id=?", (row,))
        self.message(content=block(ITEM), kind="internal_notification")
        self.peer.calls.clear()
        b2 = Binding("logical", 2, SCOPE)
        reopened = self.receiver(wake=True, binding=b2)
        self.peer.wait("inbox", 3)
        self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
        with closing(sqlite3.connect(self.host_path)) as db, db:
            db.execute("DELETE FROM messages WHERE id>?", (row,))
            db.execute("UPDATE messages SET role='user' WHERE id=?", (row,))
        self.peer.ack = lambda args, ctx: {"delivery_id": "other", "stage": "context_enqueued"}
        self.peer.wait("messages.ack", 2)
        self.peer.ack = lambda args, ctx: {"delivery_id": "d-1", "stage": "delivered"}
        self.peer.wait("messages.ack", 4)
        result = self.manual(reopened, "n", b2, lambda: PAGE, call_id="explicit")
        self.assertIn("recovery_notice", result)
        confirmed = Event()
        def accept(args, ctx):
            confirmed.set()
            return {"delivery_id": "d-1", "stage": "processed"}
        self.peer.ack = accept
        self.assertTrue(confirmed.wait(2))
        result = self.manual(reopened, "n", b2, lambda: PAGE, call_id="explicit")
        self.assertEqual(result, {**PAGE, "items": []})
        self.assertEqual(len(self.wakes), 1)

    def test_manual_wins_fetch_and_only_its_later_tool_result_can_ack(self):
        r = self.receiver(start=False)
        started, release = Event(), Event()
        self.addCleanup(release.set)
        results = []
        def fetch():
            started.set()
            release.wait(2)
            return PAGE
        # Already active but this tick has not been offered a delivery yet.
        self.peer.read = lambda *_: {"items": []}
        self.start(r, "n", "key-n", self.binding)
        self.peer.wait("inbox")
        self.message(role="tool", content=json.dumps(PAGE), tool="mayhem", call="earlier")
        worker = Thread(target=lambda: results.append(self.manual(r, "n", self.binding, fetch, call_id="explicit")))
        worker.start()
        try:
            self.assertTrue(started.wait(2))
            self.peer.read = lambda *_: PAGE
        finally:
            release.set()
            worker.join(timeout=2)
        self.assertEqual(results, [PAGE])
        self.peer.wait("inbox", 3)
        self.assertFalse(self.cards)
        self.assertEqual(self.manual(r, "n", self.binding, lambda: PAGE, call_id="other")["items"], [])
        self.message(role="tool", content=json.dumps(PAGE), tool="other", call="explicit")
        self.message(role="tool", native="other", content=json.dumps(PAGE), tool="mayhem", call="explicit")
        self.peer.wait("inbox", 5)
        self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
        r.close()
        row = self.message(role="tool", content=json.dumps(PAGE), tool="mayhem", call="explicit")
        self.receiver(wake=True, binding=Binding("logical", 2, SCOPE))
        (_, args, _), = self.peer.wait("messages.ack")
        self.assertEqual(args, {"delivery_id": "d-1", "stage": "delivered", "evidence": {
            "source": "hermes:state.db:tool-result:v1", "native_session_id": "n",
            "native_row_id": str(row), "tool_call_id": "explicit",
        }})
        self.assertFalse(self.wakes)

    def test_switch_while_auto_fetch_in_flight_cannot_dispatch_to_reused_key(self):
        fetching, release = Event(), Event()
        def fetch(args, ctx):
            if ctx["session_id"] == "logical":
                fetching.set()
                release.wait(2)
                return PAGE
            return {"items": []}
        self.peer.read = fetch
        r = self.receiver(wake=True)
        try:
            self.assertTrue(fetching.wait(2))
            self.start(r, "new", "key-n", Binding("new-logical", 1, SCOPE))
        finally:
            release.set()
        self.peer.wait("inbox", 3)
        self.assertFalse(self.wakes)
        self.assertIsNone(self.context(r, "n"))

    def test_cursor_recovery_then_stale_incarnation_never_restarts_old_lane(self):
        def read(args, ctx):
            if ctx["incarnation"] == 2:
                return PAGE
            if args == {"cursor": "old"}:
                raise CallError("cursor_expired")
            if sum(c[0] == "inbox" for c in self.peer.calls) >= 3:
                raise CallError("stale_incarnation")
            return {"items": [], "has_more": True, "next_cursor": "old"}
        self.peer.read = read
        r = self.receiver(wake=True)
        self.assertEqual([c[1] for c in self.peer.wait("inbox", 3)], [{}, {"cursor": "old"}, {}])
        with self.assertRaisesRegex(CallError, "stale_incarnation"):
            self.manual(r, "n", self.binding, lambda: (_ for _ in ()).throw(CallError("stale_incarnation")))
        self.start(r, "n", "key-n", self.binding)
        self.start(r, "n", "key-n", Binding("logical", 2, SCOPE))
        self.assertTrue(self.called.wait(2))
        self.assertEqual(self.wakes, [("key-n", block(ITEM))])
        self.assertEqual([c[2]["incarnation"] for c in self.peer.calls[:4]], [1, 1, 1, 2])

    def test_repeated_expired_continuation_pauses_auto_only(self):
        def read(args, ctx):
            if args:
                raise CallError("cursor_expired")
            return {"items": [], "has_more": True, "next_cursor": "old"}
        self.peer.read = read
        r = self.receiver()
        self.peer.wait("inbox", 4)
        page = self.manual(r, "n", self.binding, lambda: PAGE, call_id="explicit")
        self.assertEqual(page["items"], PAGE["items"])
        self.assertIn("cursor", page["recovery_notice"])
        self.assertFalse(self.cards)

    def test_known_refusal_releases_to_manual_but_uncertain_result_holds(self):
        second = {"delivery_id": "d-2", "payload": "other"}
        self.peer.read = lambda *_: {"items": [ITEM, second]}
        def post(card, *, session_key):
            self.post(card, session_key=session_key)
            return {"ok": False, "error": "consent_required"} if card["id"] == "d-1" else {
                "ok": False, "error": "timeout", "certain": False,
            }
        r = self.receiver(post=post)
        self.peer.wait("inbox", 3)
        page = self.manual(r, "n", self.binding, lambda: {"items": [ITEM, second]}, call_id="explicit")
        self.assertEqual(page["items"], [ITEM])
        self.assertIn("recovery_notice", page)
        self.assertEqual([card["id"] for _, card in self.cards], ["d-1", "d-2"])
        self.assertFalse(self.wakes)

    def test_conflicting_page_rows_wrong_recipient_and_missing_route_never_dispatch(self):
        target = {"delivery_id": "d-2", "payload": "foreign", "recipient_session_id": "different"}
        self.peer.read = lambda *_: {"items": [ITEM, {**ITEM, "payload": "conflict"}, target]}
        r = self.receiver(start=False)
        self.start(r, "n", "", self.binding)
        self.start(r, "n", None, self.binding)
        self.start(r, "", "key-n", self.binding)
        self.assertFalse(self.peer.calls)
        self.start(r, "n", "key-n", self.binding)
        self.peer.wait("inbox", 2)
        self.assertFalse(self.cards)
        page = self.manual(r, "n", self.binding, lambda: self.peer.read({}, {}), call_id="explicit")
        self.assertEqual(page["items"], [])
        self.assertIn("recovery_notice", page)

    def test_transient_heartbeat_failure_preserves_the_live_incarnation(self):
        recovered = Event()
        late_delivery = {**ITEM, "delivery_id": "after-transport-failure"}
        self.peer.read = lambda *_: {"items": [late_delivery] if recovered.is_set() else [], "has_more": False}
        attempted = []

        def heartbeat(lane):
            attempted.append(lane.binding)
            if len(attempted) == 1:
                raise CallError("mcp_unavailable")
            recovered.set()

        with patch("mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT", 0.04):
            receiver = self.receiver(start=False)
            receiver.heartbeat = heartbeat
            self.start(receiver, "n", "key-n", self.binding)
            self.assertTrue(self.called.wait(3))
            self.assertGreaterEqual(len(attempted), 2)
            self.assertTrue(all(binding is self.binding for binding in attempted))
            self.assertEqual([card["id"] for _, card in self.cards], [late_delivery["delivery_id"]])
            receiver.close()

    def test_idle_lease_is_renewed_even_during_a_slow_host_admission(self):
        release = Event()
        def slow_host(card, *, session_key):
            self.called.set()
            release.wait(2)
            return {"ok": True, "card_id": card["id"]}
        with patch("mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT", 0.04):
            r = self.receiver(post=slow_host)
            try:
                self.assertTrue(self.called.wait(2))
                beats = self.peer.wait("sessions.heartbeat", 2)
                self.assertTrue(all(args == {} and ctx == self.binding.context(SCOPE) for _, args, ctx in beats))
                self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
            finally:
                release.set()
                r.close()

    def test_request_history_persists_after_receipt_without_leaking_to_another_recipient(self):
        ask = {"delivery_id": "d-ask", "payload": {"kind": "rpc.request", "operation": "conversation.ask",
                                                   "request_id": "req-1", "payload": "question"}}
        self.peer.read = lambda *_: {"items": [ask, {**ask, "delivery_id": "other", "payload": {
            **ask["payload"], "operation": "other", "request_id": "not-an-ask"}}]}
        r = self.receiver(wake=True)
        self.assertTrue(self.called.wait(2))
        self.assertEqual(self.delivery(r).request_ids("n", "logical"), ["req-1"])
        self.message(content=block(ask), kind="internal_notification")
        self.peer.wait("messages.ack")
        r.close()
        reopened = self.receiver(start=False)
        self.assertEqual(self.delivery(reopened).request_ids("n", "logical"), ["req-1"])
        self.assertEqual(self.delivery(reopened).request_ids("n", "other"), [])
        self.assertEqual(self.delivery(reopened).request_ids("other", "logical"), [])
        with self.assertRaisesRegex(CallError, "stale_incarnation"):
            self.start(reopened, "other-native", "other-key", Binding("logical", 2, SCOPE))

    def test_reopened_generation_fences_prior_process_fetch_before_host_call(self):
        fetching, release = Event(), Event()
        def read(args, ctx):
            if ctx["incarnation"] == 1:
                fetching.set()
                release.wait(2)
                return PAGE
            return {"items": []}
        self.peer.read = read
        old = self.receiver(wake=True)
        try:
            self.assertTrue(fetching.wait(2))
            self.receiver(wake=True, binding=Binding("logical", 2, SCOPE))
        finally:
            release.set()
        self.peer.wait("inbox", 3)
        with self.assertRaisesRegex(CallError, "stale_incarnation"):
            self.manual(old, "n", self.binding, lambda: PAGE, call_id="stale")
        self.assertFalse(self.wakes)

    def test_stale_context_fences_the_old_receive_lane(self):
        fetching, release = Event(), Event()

        def read(_, context):
            if context["incarnation"] == 1:
                fetching.set()
                release.wait(2)
            return {"items": []}

        self.peer.read = read
        old = self.receiver()
        try:
            self.assertTrue(fetching.wait(2))
            current = self.receiver(binding=Binding("logical", 2, SCOPE))
            with self.assertRaisesRegex(CallError, "stale_incarnation"):
                self.store(old).verify_owner(old.current_lane("n"))
            self.assertIsNone(old.binding_failure("n", self.binding))

            self.assertIsNone(self.context(old, "n"))
            self.assertEqual(old.binding_failure("n", self.binding), "stale_incarnation")
            self.assertIsNone(current.binding_failure("n", current.current_lane("n").binding))
        finally:
            release.set()

    def test_manual_claim_fences_the_lane_when_ownership_changes_during_fetch(self):
        old = self.receiver(start=False)
        new_binding = Binding("logical", 2, SCOPE)
        self.peer.read = lambda *_: {"items": []}

        def fetch():
            self.receiver(binding=new_binding)
            return PAGE

        with self.assertRaisesRegex(CallError, "stale_incarnation"):
            self.manual(old, "n", self.binding, fetch, call_id="old-call")
        self.assertEqual(old.binding_failure("n", self.binding), "stale_incarnation")
        self.assertFalse(self.cards)

    def test_saved_pull_retries_same_row_after_lost_response_and_restart(self):
        def lost(args, context):
            raise CallError('mcp_response_unavailable')

        self.peer.ack = lost
        receiver = self.receiver()
        self.assertTrue(self.called.wait(2))
        self.card()
        offered = self.context(receiver, 'n')
        row = self.message(content='typed', api='typed\n\n' + offered)
        first = self.peer.wait('messages.ack')[0][1]
        receiver.close()
        self.assertEqual(first['stage'], 'context_enqueued')
        self.assertEqual(first['evidence']['native_row_id'], str(row))
        self.peer.calls.clear()
        self.peer.ack = lambda args, ctx: {'delivery_id': 'd-1', 'stage': 'context_enqueued'}
        reopened = self.receiver(binding=Binding('logical', 2, SCOPE))
        retry = self.peer.wait('messages.ack')[0][1]
        self.assertEqual(retry, {**first, 'evidence': {**first['evidence'], 'incarnation': 2}})
        self.assertIsNone(self.context(reopened, 'n'))
        self.peer.wait('inbox', 3)
        self.assertEqual(len(self.cards), 1)
        self.assertFalse(self.wakes)

    def test_restart_after_context_return_never_offers_again_without_a_proven_sidecar(self):
        r = self.receiver()
        self.assertTrue(self.called.wait(2))
        self.card()
        offered = self.context(r, "n")
        self.assertIsNotNone(offered)
        r.close()
        b2 = Binding("logical", 2, SCOPE)
        reopened = self.receiver(binding=b2)
        self.assertIsNone(self.context(reopened, "n"))
        self.assertIn("recovery_notice", self.manual(reopened, "n", b2, lambda: PAGE, call_id="explicit"))
        self.assertFalse(any(c[0] == "messages.ack" for c in self.peer.calls))
        row = self.message(content="typed", api="typed\n\n" + offered)
        (_, args, _), = self.peer.wait("messages.ack")
        self.assertEqual((args["evidence"]["native_row_id"], args["evidence"]["incarnation"]), (str(row), 2))
        self.assertEqual(len(self.cards), 1)

    def test_stop_during_manual_fetch_does_not_yield_body_or_claim_delivery(self):
        r = self.receiver(start=False)
        started, release = Event(), Event()
        def fetch():
            started.set()
            release.wait(2)
            return PAGE
        results = []
        def manual():
            try:
                results.append(self.manual(r, "n", self.binding, fetch, call_id="stopped"))
            except CallError as error:
                results.append(error.code)
        reader = Thread(target=manual)
        reader.start()
        try:
            self.assertTrue(started.wait(2))
            self.assertFalse(r.stop("n"))
        finally:
            release.set()
            reader.join(2)
        self.assertEqual(results, ["stale_incarnation"])
        self.assertEqual(self.manual(r, "n", self.binding, lambda: PAGE, call_id="new"), PAGE)

    def test_journal_with_unsafe_permissions_cannot_return_or_dispatch_peer_content(self):
        r = self.receiver(start=False)
        self.assertEqual(self.manual(r, "n", self.binding, lambda: {"items": []}, call_id="setup"), {"items": []})
        r.stop("n")
        self.store(r).path.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private"):
            self.start(r, "n", "key-n", self.binding)
        with self.assertRaisesRegex(ValueError, "private"):
            self.manual(r, "n", self.binding, lambda: PAGE, call_id="unsafe")
        self.assertTrue(r.stop("n"))
        self.assertFalse(self.cards)
