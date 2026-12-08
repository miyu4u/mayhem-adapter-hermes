"""Discord command execution against a disposable Core (set MAYHEM_BIN_DIR).

Run with the Hermes interpreter providing discord.py. Gateway admission and native
session lookup are supplied at the route seam; test_discord_native covers those.
"""

import importlib.util
import json
import os
import sqlite3
import sys
import unittest
from contextlib import closing
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from core_layout import core_fixtures


@unittest.skipUnless(os.environ.get("MAYHEM_BIN_DIR"), "requires built Core, migrations and stdio binaries")
class DiscordCoreProgress(unittest.TestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"
        e2e = core_fixtures()
        with patch.object(sys, "path", [str(e2e), *sys.path]):
            Lab = importlib.import_module("six_lab").Lab

        name = "discord_progress_adapter"
        spec = importlib.util.spec_from_file_location(name, source / "__init__.py", submodule_search_locations=[str(source)])
        assert spec and spec.loader
        package = importlib.util.module_from_spec(spec)
        sys.modules[name] = package
        spec.loader.exec_module(package)
        create_discord_surface = importlib.import_module(name + ".main").create_discord_surface
        create_gateway = importlib.import_module(name + ".main").create_gateway
        self.create_gateway = create_gateway
        MCPAdapter = importlib.import_module(name + ".connector.adapter.mcp_adapter").MCPAdapter
        MCPClient = importlib.import_module(name + ".connector.mcp.client").MCPClient
        StreamableHTTPTransport = importlib.import_module(name + ".connector.mcp.transports.streamable_http").StreamableHTTPTransport

        # Case 100 grants H1 discovery/send, puts P2 in its scope and H2 outside it.
        lab = self.lab = Lab(100)
        self.addCleanup(lab.resources.close)
        # Extend only the disposable fixture credentials for filters and RPC lookup.
        six_lab = sys.modules["six_lab"]
        original_grants = six_lab.grants

        def progress_grants(case, alias, scope):
            entries = original_grants(case, alias, scope)
            if alias in {"H1", "P2"}:
                for action, relation in (("list-cwd", None), ("list-machine", None), ("ask", ("session", "scope_recipient")),
                                         ("status", ("request", "rpc_party")), ("rpc.lookup", ("session", "rpc_requester"))):
                    entry: dict[str, object] = {"tool": "mayhem_ops" if "." in action else "mayhem", "action": action}
                    if relation:
                        entry["resource"] = {"kind": relation[0], "relation": relation[1]}
                    entries[0]["invoke"].append(entry)
            return entries

        with patch.object(six_lab, "grants", progress_grants):
            lab._broker()
        # Exercise Discord Markdown escaping on every run, independent of the temporary prefix.
        lab.cwds["P2"] = lab.cwds["P2"] / "team_alpha"
        self.adapters = {}
        self.clients = {}
        self.ids = {}
        for alias in ("H1", "P2", "H2"):
            client = self.clients[alias] = MCPAdapter(MCPClient(StreamableHTTPTransport(lab.url + "/mcp", lab.token_files[alias])))
            adapter = create_gateway(lab.homes[alias], lab._scope(alias), alias, client,
                                    session_cwd=lambda _, cwd=str(lab.cwds[alias]): cwd)
            self.adapters[alias] = adapter
            self.addCleanup(adapter.unload)
            self.ids[alias] = adapter.service.bind(alias).session_id
            if alias == "H1":
                self.route = create_discord_surface(adapter, {"hermes_profile": "fixture", "guild_id": "101", "parent_id": "102",
                                                    "thread_id": "103", "user_id": "104"})
        self.connection = self.route.connection = object()
        DiscordSession = importlib.import_module(name + ".surface.discord.turns").DiscordSession
        self.pin = self.route.turns.session = DiscordSession("H1", "thread")
        self.enterContext(patch.object(self.route, "_admit", return_value=True))
        self.interactions = count(1)

    def command(self, action, **options):
        event = SimpleNamespace(id=next(self.interactions), application_id=105, user=SimpleNamespace(id=104))
        return self.route._execute(self.connection, event, action, options)

    def test_list_excludes_other_profile_and_preserves_peer_metadata(self):
        display = self.command("list", next_page=False)
        self.assertEqual(self.route.page.ids, (self.ids["P2"],))
        self.assertIn(self.ids["P2"], display)
        self.assertNotIn(self.ids["H2"], display)
        self.assertIn('machine_name: ""', display)
        escape = importlib.import_module("discord.utils").escape_markdown
        self.assertIn(escape(str(self.lab.cwds["P2"])), display)

    def test_send_creates_one_delivery_without_rpc_and_rejection_changes_nothing(self):
        body = "first line\n둘째 줄"
        accepted = self.command("send", to=self.ids["P2"], text=body)
        db = self.lab.db

        def counts():
            return tuple(db.execute("SELECT count(*), count(request_key), (SELECT count(*) FROM deliveries) FROM messages").fetchone())

        self.assertEqual(counts(), (1, 0, 1))
        row = db.execute("""SELECT m.message_key, d.delivery_key, m.payload, s.session_key
                            FROM deliveries d JOIN messages m ON m.id=d.ref_message_id
                            JOIN sessions s ON s.id=d.ref_recipient_session_id""").fetchone()
        self.assertIn(f"Send accepted by broker: {row[0]}, delivery {row[1]}.", accepted)
        self.assertEqual(row[3], self.ids["P2"])
        self.assertEqual(json.loads(row[2]), body)
        rejected = self.command("send", to=self.ids["H2"], text="out of scope")
        self.assertTrue(rejected.startswith("Send not applied:"), rejected)
        self.assertEqual(counts(), (1, 0, 1))

    def test_reconnect_preserves_history_and_pending_intent_without_dispatch(self):
        db, adapter = self.lab.db, self.adapters["H1"]
        client = self.clients["H1"]
        peer, sender = self.ids["P2"], self.ids["H1"]
        accepted = self.command("send", to=peer, text="history")
        self.assertIn("Send accepted by broker:", accepted)
        # A lost transport response leaves an intent without a receipt.
        error = importlib.import_module("discord_progress_adapter.connector.adapter.interface").CallError
        with patch.object(client, "send", side_effect=error("mcp_response_unavailable")):
            self.command("send", to=peer, text="pending")
        journal, = (adapter.home / "mayhem/outbound").glob("*.sqlite")

        def pending():
            with closing(sqlite3.connect(journal.as_uri() + "?mode=ro", uri=True)) as local:
                return local.execute("SELECT key, target, body FROM intent WHERE pending=1").fetchall()

        def session():
            row, = db.execute("SELECT session_key, incarnation, introduction FROM sessions WHERE principal='six-H1'")
            return tuple(row)

        def history():
            return [tuple(row) for row in db.execute("""SELECT m.message_key, m.payload FROM messages m
                JOIN sessions s ON s.id=m.ref_sender_session_id WHERE s.session_key=?""", (sender,))]

        before, messages = pending(), history()
        self.assertEqual([row[1:] for row in before], [(peer, "pending")])
        self.assertEqual([json.loads(row[1]) for row in messages], ["history"])
        self.assertEqual(session(), (sender, 1, "H1"))
        adapter.service._introduction = "must not replace original on resume"
        with patch.object(client._client, "call_tool", wraps=client._client.call_tool) as calls:
            self.assertIn("reconnected to the same session", self.command("reconnect"))
        self.assertEqual([call.args[1]["action"] for call in calls.call_args_list], ["sessions.register"])
        self.assertEqual(session(), (sender, 2, "H1"))
        self.assertEqual(history(), messages)
        self.assertEqual(pending(), before)

    def test_cwd_and_machine_filters_use_exact_core_intersection(self):
        actor = self.adapters["H1"]
        own = actor.session_cwd("H1")
        spaced = str(self.lab.root / "two words")
        peers = self.adapters["P2"]

        def register(native, machine, cwd):
            peer = self.create_gateway(peers.home / native, peers.scope, native, self.clients["P2"],
                               machine_name=machine, session_cwd=lambda _: cwd)
            self.addCleanup(peer.unload)
            return peer.service.bind(native).session_id

        a = register("desk-own", "desk", own)
        b = register("desk-spaced", "desk", spaced)
        c = register("laptop-spaced", "laptop", spaced)
        for action, options, expected in (
            ("list-cwd", {}, {a}), ("list-cwd", {"cwd": spaced}, {b, c}),
            ("list-machine", {"machine_name": "desk"}, {a, b}),
            ("list", {"machine_name": "desk", "cwd": spaced}, {b}),
        ):
            with self.subTest(action=action, options=options):
                self.command(action, next_page=False, **options)
                self.assertEqual(set(self.route.page.ids), expected)
        display = self.command("list-machine", next_page=False)
        self.assertIn("Machine: Unspecified", display)
        self.assertIn(self.ids["P2"], self.route.page.ids)

    def test_direct_command_counts_dispatch(self):
        with patch.object(self.clients["H1"]._client, "call_tool", wraps=self.clients["H1"]._client.call_tool) as calls:
            for target, body in (("", "body"), (self.ids["P2"], "  ")):
                self.assertIn("required", self.command("send", to=target, text=body))
            calls.assert_not_called()
            self.assertIn("Send accepted", self.command("send", to=self.ids["P2"], text="one\ntwo"))
            self.assertEqual([c.args[1]["action"] for c in calls.call_args_list], ["send"])

    def test_reset_retires_session_and_prevents_commands(self):
        self.command("list", next_page=False)
        self.assertIs(self.route.turns.current(), self.pin)
        self.route.reset(old_session_id="H1")
        self.assertIsNone(self.route.turns.current())
        self.assertIn("Send Hermes a message in this thread", self.command("list", next_page=False))
        self.assertIn("error", self.chat_tool("send", {"recipient_session_id": self.ids["P2"], "text": "stale"}, "stale-call"))
        self.assertEqual(self.lab.db.execute("SELECT count(*) FROM messages").fetchone()[0], 0)

    def test_command_and_chat_share_core_session(self):
        self.assertIn("Send accepted", self.command("send", to=self.ids["P2"], text="command"))
        result = self.chat_tool("send", {"recipient_session_id": self.ids["P2"], "text": "chat"}, "chat-call")
        self.assertNotIn("error", result)
        rows = self.lab.db.execute("""SELECT s.session_key, m.payload FROM messages m
            JOIN sessions s ON s.id=m.ref_sender_session_id""").fetchall()
        self.assertCountEqual([(row[0], json.loads(row[1])) for row in rows],
                              [(self.ids["H1"], "command"), (self.ids["H1"], "chat")])

    def test_corrupt_outbound_preserves_list_and_incoming_question_status(self):
        adapter, peer = self.adapters["H1"], self.adapters["P2"]
        pb = peer.service.bind("P2")
        incoming = peer.service.submit_outbound(pb.context(peer.scope), "before-corruption", "ask",
                                        {"recipient_session_id": self.ids["H1"], "text": "question"})["request_id"]
        with adapter.discord_store.journal() as db, db:
            db.executemany("INSERT INTO question VALUES(?,?,?)", [("H1", self.ids["H1"], rid) for rid in (incoming, "req_missing")])
        self.command("send", to=self.ids["P2"], text="before-corruption")
        journal, = (adapter.home / "mayhem/outbound").glob("*.sqlite")
        journal.write_bytes(b"invalid fixture sqlite")

        def counts():
            return tuple(self.lab.db.execute("SELECT count(*), count(request_key), (SELECT count(*) FROM deliveries) FROM messages").fetchone())

        before = counts()
        with patch.object(self.clients["H1"]._client, "call_tool", wraps=self.clients["H1"]._client.call_tool) as calls:
            self.assertIn(self.ids["P2"], self.command("list", next_page=False))
            history = self.command("history")
            self.assertIn("outgoing: unavailable", history)
            self.assertIn(f'incoming "{incoming}": pending', history)
            self.assertIn('incoming "req_missing": unavailable', history)
            self.assertIn("unavailable", self.command("send", to=self.ids["P2"], text="cannot persist"))
            self.assertCountEqual([c.args[1]["action"] for c in calls.call_args_list], ["list", "status", "status"])
        self.assertEqual(before, counts())

    def chat_tool(self, action, args, call_id):
        # The native admission path is exercised separately by test_discord_chat.
        # Drive the registered middleware and tool with the same Discord turn ID.
        chat = importlib.import_module("discord_progress_adapter.surface.discord.chat")
        ctx = Mock()
        ctx.turn_origin.return_value = ctx.in_delegated_child.return_value = ctx.fork_origin.return_value = False
        main = importlib.import_module("discord_progress_adapter.main")
        adapter = self.adapters["H1"]
        main.register_discord_chat(ctx, self.route, adapter, main.HermesToolsSurface(lambda request: adapter.submit("tools", request)))
        handle = ctx.register_tool.call_args.args[3]
        around = ctx.register_middleware.call_args.args[1]
        with patch.object(chat, "_local_session", return_value=False), patch.object(
            self.route.turns, "permits",
            side_effect=lambda native, turn: native == "H1" and turn == "fixture-turn" and self.route.turns.current() is self.pin,
        ):
            return json.loads(around("mayhem", "H1", "fixture-turn", call_id,
                                     lambda: handle({"action": action, "args": args}, session_id="H1")))

    def lost_receipt(self, action):
        client = self.clients["H1"]._client
        client_call = client.call_tool
        error = importlib.import_module("discord_progress_adapter.connector.mcp.transports.interface").MCPError
        args = {"recipient_session_id": self.ids["P2"], "text": "lost receipt"}
        state = {}

        def after_accept(tool, payload, **exchange):
            op, context = payload["action"], payload["context"]
            if op == action:
                # The real HTTP exchange and Core commit have completed. Lose the
                # decoded response at the MCP client boundary, not on the wire.
                state["receipt"] = client_call(tool, payload, **exchange)["structuredContent"]
                state["key"] = context["idempotency_key"]
                raise error("mcp_response_unavailable")
            if op == "rpc.lookup":
                self.assertEqual(context["idempotency_key"], state["key"])
                # A lookup response can also be unavailable to the caller.
                return {"structuredContent": {"outcome": "ambiguous"}}
            return client_call(tool, payload, **exchange)

        with patch.object(client, "call_tool", side_effect=after_accept):
            self.assertIn("error", self.chat_tool(action, args, "replayed-tool-call"))
        self.assertIn("receipt", state)
        return args, state

    def recovery_rows(self):
        return [tuple(row) for row in self.lab.db.execute("""SELECT m.message_key, d.delivery_key, m.request_key,
            m.rpc_deadline_at, m.payload, s.session_key FROM messages m JOIN deliveries d ON d.ref_message_id=m.id
            JOIN sessions s ON s.id=d.ref_recipient_session_id""")]

    def recipient_items(self):
        peer = self.adapters["P2"]
        binding = peer.service.bind("P2")
        page = self.clients["P2"].read_inbox(binding.context(peer.scope))
        # A second page would itself violate the expected single-delivery inbox.
        self.assertFalse(page.get("has_more", False))
        return page["items"]

    def test_send_response_lost_then_reconnect_and_replay_same_tool_call(self):
        args, state = self.lost_receipt("send")
        before = self.recovery_rows()
        self.assertEqual(len(before), 1)
        sender, = self.lab.db.execute("""SELECT s.session_key FROM messages m
            JOIN sessions s ON s.id=m.ref_sender_session_id""").fetchone()
        self.assertEqual(sender, self.ids["H1"])
        self.assertEqual(before[0][:3], (state["receipt"]["message_id"], state["receipt"]["delivery_id"], None))
        self.assertEqual((json.loads(before[0][4]), before[0][5]), (args["text"], self.ids["P2"]))
        items = self.recipient_items()
        self.assertEqual([(item["delivery_id"], item["payload"]) for item in items],
                         [(state["receipt"]["delivery_id"], args["text"])])
        self.assertIn("reconnected to the same session", self.command("reconnect"))
        client = self.clients["H1"]._client
        with patch.object(client, "call_tool", wraps=client.call_tool) as calls:
            recovered = self.chat_tool("send", args, "replayed-tool-call")
        self.assertEqual([c.args[1]["action"] for c in calls.call_args_list], ["send"])
        self.assertEqual(calls.call_args.args[1]["context"]["idempotency_key"], state["key"])
        self.assertEqual((recovered["message_id"], recovered["delivery_id"]), before[0][:2])
        self.assertEqual(self.recovery_rows(), before)
        items = self.recipient_items()
        self.assertEqual([(item["delivery_id"], item["payload"]) for item in items],
                         [(recovered["delivery_id"], args["text"])])

    def test_ask_ambiguous_then_found_preserves_key_id_deadline_and_row(self):
        args, state = self.lost_receipt("ask")
        before = self.recovery_rows()
        self.assertEqual(len(before), 1)
        self.assertEqual(before[0][2], state["receipt"]["request_id"])
        self.assertIsNotNone(before[0][3])
        def assert_original_question():
            items = self.recipient_items()
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["delivery_id"], before[0][1])
            payload = items[0]["payload"]
            self.assertEqual((payload["kind"], payload["operation"], payload["request_id"], payload["payload"]),
                             ("rpc.request", "conversation.ask", state["receipt"]["request_id"], args["text"]))

        assert_original_question()
        self.assertIn("reconnected to the same session", self.command("reconnect"))
        client = self.clients["H1"]._client
        for ambiguous in (True, False):
            probe = Mock(return_value={"structuredContent": {"outcome": "ambiguous"}}) if ambiguous else Mock(wraps=client.call_tool)
            with patch.object(client, "call_tool", probe):
                result = self.chat_tool("ask", args, "replayed-tool-call")
            probe.assert_called_once()
            tool, payload = probe.call_args.args
            op, actual, ctx = payload["action"], payload["args"], payload["context"]
            self.assertEqual((tool, op), ("mayhem_ops", "rpc.lookup"))
            self.assertEqual(ctx["idempotency_key"], state["key"])
            self.assertEqual(actual, {"target_session_id": args["recipient_session_id"], "operation": "conversation.ask", "payload": args["text"]})
            if ambiguous:
                self.assertEqual(result, {"error": "uncertain"})
            else:
                self.assertEqual(result["request_id"], before[0][2])
            self.assertEqual(self.recovery_rows(), before)
            assert_original_question()
