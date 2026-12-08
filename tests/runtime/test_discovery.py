import json
from contextlib import closing
from functools import partial
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from mayhem_interconnect_adapter_hermes.main import create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from connector_fixture import ToolPeer


class Client(MCPAdapter):
    def __init__(self):
        super().__init__(ToolPeer(lambda *args: self.call(*args)))
        self.calls = []
        self.generation = 0

    def call(self, tool, action, args, context):
        self.calls.append((tool, action, dict(args)))
        if action == "sessions.register":
            self.generation += 1
            return {"session_id": "exact-id", "incarnation": self.generation, "resume_secret": f"secret-{self.generation}"}
        if action == "status":
            return {"request_id": args["request_id"], "status": "accepted"}
        return {"items": [], "next_cursor": "cursor token"}


class DiscoveryTests(unittest.TestCase):
    def test_corrupt_outbound_recovery_does_not_block_reads_or_dispatch_unjournaled_work(self):
        with TemporaryDirectory() as temp:
            client = Client()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", client)
            def run(action, args, call_id=None):
                return json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": action, "args": args},
                                                 session_id="native", tool_call_id=call_id))

            run("list", {})
            binding = adapter.service.bind("native")
            path = adapter.service._journal._path(binding.context(adapter.scope))
            path.parent.mkdir(parents=True)
            path.write_bytes(b"not a sqlite database")
            adapter.service.invalidate("native")
            with patch.object(adapter.service, "recover_outbound", wraps=adapter.service.recover_outbound) as recover:
                self.assertIn("items", run("list", {}))
                self.assertEqual(run("status", {"request_id": "r"}), {"request_id": "r", "status": "accepted"})
                for action in ("send", "ask"):
                    result = run(action, {"recipient_session_id": "peer", "text": "hello"}, action)
                    self.assertEqual(result, {"error": "mayhem_binding_unavailable"})
                self.assertEqual(recover.call_count, 1)
                adapter.service.invalidate("native")
                self.assertIn("items", run("list", {}))
                self.assertEqual(recover.call_count, 2)
            self.assertFalse(any(call[1] in {"send", "ask"} for call in client.calls))
            self.assertEqual(path.read_bytes(), b"not a sqlite database")

    def test_stale_binding_stops_the_read_but_an_unrelated_refused_send_does_not(self):
        for code in ("stale_incarnation", "forbidden"):
            with self.subTest(code=code), TemporaryDirectory() as temp:
                client = Client()
                adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", client)
                HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list", "args": {}}, session_id="native")
                binding = adapter.service.bind("native")
                context = binding.context(adapter.scope)
                with patch.object(client, "send", side_effect=CallError("mcp_response_unavailable")):
                    with self.assertRaises(CallError):
                        adapter.service.submit_outbound(context, "call", "send",
                                                        {"recipient_session_id": "peer", "text": "hello"})
                adapter.service.invalidate("native")
                original = client.call
                def call(tool, action, args, context):
                    if action == "send":
                        raise CallError(code)
                    return original(tool, action, args, context)
                client.call = call
                result = json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list", "args": {}}, session_id="native"))
                if code == "stale_incarnation":
                    self.assertEqual(result, {"error": code})
                    self.assertNotEqual(client.calls[-1][1], "list")
                else:
                    self.assertIn("items", result)
                    self.assertEqual(client.calls[-1][1], "list")
                    denied = HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "send", "args": {"recipient_session_id": "peer", "text": "hello"}},
                                            session_id="native", tool_call_id="call")
                    self.assertEqual(json.loads(denied), {"error": "forbidden"})

    def test_resume_replays_pending_send_with_original_key(self):
        class Peer(Client):
            def __init__(self):
                super().__init__()
                self.keys = []

            def call(self, tool, action, args, context):
                if action == "send":
                    self.keys.append(context["idempotency_key"])
                    if len(self.keys) == 1:
                        raise CallError("mcp_response_unavailable")
                    return {"message_id": "m", "delivery_id": "d"}
                return super().call(tool, action, args, context)

        with TemporaryDirectory() as temp:
            peer = Peer()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", peer)
            args = {"action": "send", "args": {"recipient_session_id": "peer", "text": "hello"}}
            self.assertEqual(json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(args, session_id="native", tool_call_id="call")),
                             {"error": "mcp_response_unavailable"})
            adapter.service.invalidate("native")
            self.assertIn("items", json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list", "args": {}},
                                                            session_id="native")))
            self.assertEqual(len(peer.keys), 2)
            self.assertEqual(peer.keys[0], peer.keys[1])
            self.assertEqual(json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(args, session_id="native", tool_call_id="call")),
                             {"message_id": "m", "delivery_id": "d"})
            self.assertEqual(len(peer.keys), 2)

    def test_ask_replay_keeps_acceptance_after_explicit_status(self):
        class Peer(Client):
            def call(self, tool, action, args, context):
                if action == "sessions.register":
                    return super().call(tool, action, args, context)
                self.calls.append((tool, action, dict(args)))
                return {"ask": {"request_id": "r1", "status": "accepted"},
                        "status": {"request_id": "r1", "status": "succeeded", "result": "answer"}}[action]

        with TemporaryDirectory() as temp:
            peer = Peer()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", peer)
            def run(action, **args):
                return json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": action, "args": args}, session_id="native",
                                                 tool_call_id="call" if action == "ask" else "query"))
            args = {"recipient_session_id": "peer", "text": "question"}
            receipt = run("ask", **args)
            self.assertEqual(receipt, {"request_id": "r1", "status": "accepted"})
            self.assertEqual(run("status", request_id="r1")["result"], "answer")
            self.assertEqual(run("ask", **args), receipt)
            self.assertEqual(run("ask", **{**args, "text": "changed"}), {"error": "idempotency_conflict"})
            self.assertEqual([c[1] for c in peer.calls], ["sessions.register", "ask", "status"])

    def test_lost_ask_recovers_answer_without_redundant_status(self):
        class RecoveringClient(Client):
            def call(self, tool, action, args, context):
                if action == "sessions.register":
                    return super().call(tool, action, args, context)
                self.calls.append((tool, action, dict(args)))
                if action == "ask":
                    raise CallError("mcp_response_unavailable")
                if action == "rpc.lookup":
                    return {"outcome": "found", "record": {
                        "request_id": "recovered", "status": "succeeded", "result": "peer response"}}
                raise AssertionError(action)

        with TemporaryDirectory() as temp:
            client = RecoveringClient()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", client)
            args = {"action": "ask", "args": {"recipient_session_id": "peer", "text": "original body"}}
            first = json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(args, session_id="native", tool_call_id="call"))
            self.assertEqual(first, {"request_id": "recovered", "status": "succeeded", "result": "peer response"})
            self.assertEqual([c[1] for c in client.calls], ["sessions.register", "ask", "rpc.lookup"])
            repeated = json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(args, session_id="native", tool_call_id="call"))
            self.assertEqual(repeated, first)
            self.assertEqual([c[1] for c in client.calls], ["sessions.register", "ask", "rpc.lookup"])

    def test_status_and_recovered_ask_surface_preserve_broker_outcomes(self):
        with TemporaryDirectory() as temp:
            client = Client()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "", client)
            outcomes = [
                {"request_id": "r0", "status": "accepted"},
                {"request_id": "r1", "status": "running"},
                {"request_id": "rc", "status": "cancel_requested"},
                {"request_id": "r2", "status": "succeeded", "result": "actual peer answer"},
                {"request_id": "r3", "status": "failed", "error": "failure"},
                {"request_id": "r4", "status": "uncertain"},
                {"request_id": "r5"},
                {"request_id": "r6", "status": "succeeded"},
            ]
            def call(index):
                return json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(
                    {"action": "ask", "args": {"recipient_session_id": "peer", "text": "question"}},
                    session_id="native", tool_call_id=str(index)))
            with patch.object(adapter.service, "submit_outbound",
                              side_effect=lambda context, call_id, action, args: outcomes[int(call_id)]):
                for index, outcome in enumerate(outcomes):
                    actual = call(index)
                    self.assertEqual(actual, outcome)
            self.assertEqual([entry[1] for entry in client.calls], ["sessions.register"])

            def status(tool, action, args, context):
                client.calls.append((tool, action, dict(args)))
                return next(item for item in outcomes if item["request_id"] == args["request_id"])
            client.call = status
            for outcome in outcomes:
                result = json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle(
                    {"action": "status", "args": {"request_id": outcome["request_id"]}},
                    session_id="native"))
                self.assertEqual(result, outcome)
            self.assertEqual([entry[1] for entry in client.calls[1:]], ["status"] * len(outcomes))

    def test_registration_resume_and_filtered_cursor(self):
        with TemporaryDirectory() as temp:
            client = Client()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "intro", client,
                                    session_cwd=lambda session_id: "/work with spaces")
            def call(action, args):
                return json.loads(HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": action, "args": args}, session_id="native"))

            call("list-cwd", {})
            self.assertEqual(client.calls[0][2]["cwd"], "/work with spaces")
            self.assertEqual(client.calls[-1][1:], ("list-cwd", {"cwd": "/work with spaces"}))
            call("list", {"cursor": "cursor token", "cwd": "/work with spaces", "machine_name": "M"})
            self.assertEqual(client.calls[-1][2], {"cursor": "cursor token", "cwd": "/work with spaces", "machine_name": "M"})
            adapter.service.invalidate("native")
            call("list-machine", {"machine_name": "M"})
            registration = [entry for entry in client.calls if entry[1] == "sessions.register"][-1][2]
            self.assertEqual(registration["resume_session_id"], "exact-id")
            self.assertEqual(registration["cwd"], "/work with spaces")

    def test_no_default_is_not_guessed(self):
        with TemporaryDirectory() as temp:
            client = Client()
            adapter = create_gateway(Path(temp), {"workspace": "w", "profile": "p"}, "intro", client)
            HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list-cwd", "args": {}}, session_id="native")
            self.assertNotIn("cwd", client.calls[0][2])
            self.assertEqual(client.calls[-1][1:], ("list-cwd", {}))

    def test_implicit_cwd_resolves_symlink_but_explicit_filter_keeps_its_spelling(self):
        with TemporaryDirectory() as temp:
            home = Path(temp)
            physical = home.resolve() / "work with spaces"
            alias = home / "alias"
            physical.mkdir()
            alias.symlink_to(physical, target_is_directory=True)
            with closing(sqlite3.connect(home / "state.db")) as db, db:
                db.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, cwd TEXT)")
                db.execute("INSERT INTO sessions VALUES (?, ?)", ("native", str(alias)))
            client = Client()
            adapter = create_gateway(home, {"workspace": "w", "profile": "p"}, "intro", client)
            HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list-cwd", "args": {}}, session_id="native")
            self.assertEqual(client.calls[0][2]["cwd"], str(physical))
            self.assertEqual(client.calls[-1][2], {"cwd": str(physical)})
            HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list-cwd", "args": {"cwd": str(alias)}}, session_id="native")
            self.assertEqual(client.calls[-1][2], {"cwd": str(alias)})

    def test_exact_persisted_native_cwd_and_absent_row(self):
        with TemporaryDirectory() as temp:
            home = Path(temp)
            with closing(sqlite3.connect(home / "state.db")) as db, db:
                db.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, cwd TEXT)")
                db.executemany("INSERT INTO sessions VALUES (?, ?)",
                               [("native", "/path with spaces"), ("other", "/wrong")])
            client = Client()
            adapter = create_gateway(home, {"workspace": "w", "profile": "p"}, "intro", client)
            HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list-cwd", "args": {}}, session_id="native")
            self.assertEqual(client.calls[0][2]["cwd"], "/path with spaces")
            self.assertEqual(client.calls[-1][2], {"cwd": "/path with spaces"})
            HermesToolsSurface(partial(adapter.submit, "tools")).handle({"action": "list-cwd", "args": {}}, session_id="missing")
            self.assertNotIn("cwd", client.calls[-2][2])
            self.assertEqual(client.calls[-1][2], {})


if __name__ == "__main__":
    unittest.main()
