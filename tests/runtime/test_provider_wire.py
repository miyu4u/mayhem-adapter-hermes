"""Opt-in installed Hermes provider-wire and native transcript integration test."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
import unittest

SOURCE = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"
SESSION = "wire_native_session"
CALL_ID = "call_wire_inbox"
DELIVERY = "dly-wire-fixture"
MIXED = [
    {"delivery_id": "ask-delivery-1", "payload": {"kind": "rpc.request", "operation": "conversation.ask",
     "request_id": "request-1@peer\n", "payload": "first @peer\x01"}},
    {"delivery_id": "ask-delivery-2", "payload": {"kind": "rpc.request", "operation": "conversation.ask",
     "request_id": "request-2", "payload": "second body"}},
    {"delivery_id": DELIVERY, "payload": "synthetic inbox body"},
]
OPS_STEPS = (
    ("sessions.close", {}, {"error": "invalid_input"}),
    ("messages.status", {"message_id": "sent"}, {"message_id": "sent", "status": "delivered"}),
    ("messages.status", {"message_id": "not-mine"}, {"error": "forbidden"}),
    ("sessions.update_introduction", {"introduction": "Updated fixture introduction."},
     {"session_id": "fixture-binding", "introduction": "Updated fixture introduction."}),
    ("messages.status", {"message_id": "sent", "session_id": "an-unowned-session"}, {"error": "invalid_input"}),
)


def native_probe(port):
    # These are the installed host's actual loader, agent, dispatcher and store.
    from hermes_cli.plugins import get_plugin_manager
    from mayhem_interconnect_adapter_hermes.session_storage import LegacySessionAdapter, SessionAdapter, SessionStorage
    from run_agent import AIAgent

    get_plugin_manager().discover_and_load()
    with SessionStorage(LegacySessionAdapter(), SessionAdapter()) as store:
        agent = AIAgent(
            base_url=f"http://127.0.0.1:{port}/v1", api_key="fixture-provider-key",
            provider="custom", api_mode="chat_completions", model="fixture-model",
            enabled_toolsets=["mayhem"], session_id=SESSION, **store.agent_kwargs(),
            max_iterations=len(OPS_STEPS) + 2, quiet_mode=True, skip_memory=True, skip_context_files=True,
            skip_background_review=True, ephemeral_system_prompt="Synthetic test.",
        )
        try:
            result = agent.run_conversation(user_message="Run the next scripted Mayhem operation.")
            assert result.get("completed") is True
        finally:
            agent.close()
    print("native_conversation_completed")


class Loopback(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def send_json(self, data, status=200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/v1/chat/completions":
            self.server.timeline.append(("provider", "completion"))
            self.server.provider.append(request)
            index = len(self.server.provider) - 1
            if self.server.scenario == "operations" and index < len(OPS_STEPS):
                action, args, _ = OPS_STEPS[index]
                message = {"role": "assistant", "content": None, "tool_calls": [{
                    "id": f"call_ops_{index}", "type": "function", "function": {
                        "name": "mayhem_ops", "arguments": json.dumps({"action": action, "args": args}),
                    },
                }]}
                finish = "tool_calls"
            elif self.server.scenario == "inbox" and index == 0:
                message = {"role": "assistant", "content": None, "tool_calls": [{
                    "id": CALL_ID, "type": "function", "function": {
                        "name": "mayhem", "arguments": json.dumps({"action": "inbox", "args": {}}),
                    },
                }]}
                finish = "tool_calls"
            else:
                message = {"role": "assistant", "content": "Scripted operation completed."}
                finish = "stop"
            if request.get("stream"):
                delta = dict(message)
                if "tool_calls" in delta:
                    delta["tool_calls"][0]["index"] = 0
                chunks = [
                    {"id": "fixture-completion", "object": "chat.completion.chunk", "created": 1,
                     "model": "fixture-model", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
                    {"id": "fixture-completion", "object": "chat.completion.chunk", "created": 1,
                     "model": "fixture-model", "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]},
                ]
                body = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks).encode() + b"data: [DONE]\n\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_json({"id": "fixture-completion", "object": "chat.completion", "created": 1,
                            "model": "fixture-model", "choices": [{"index": 0, "message": message,
                            "finish_reason": finish}], "usage": {"prompt_tokens": 1,
                            "completion_tokens": 1, "total_tokens": 2}})
            return
        if self.path != "/mcp" or self.headers.get("Authorization") != "Bearer fixture-only":
            self.send_error(403)
            return
        method = request["method"]
        if method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": "2025-03-26", "capabilities": {},
                      "serverInfo": {"name": "scripted"}}
        else:
            params = request["params"]
            args = params["arguments"]
            self.server.timeline.append((params["name"], args["action"]))
            self.server.calls.append((params["name"], args["action"], args["args"], args["context"]))
            error = False
            if args["action"] == "sessions.register":
                data = {"session_id": "fixture-binding", "incarnation": 1,
                        "resume_secret": "private-resume-sentinel"}
            elif args["action"] == "inbox":
                data = {"items": [{**item, "resume_secret": "private-resume-sentinel"} for item in MIXED]}
            elif args["action"] == "messages.ack":
                with closing(sqlite3.connect(self.server.db_uri, uri=True)) as db:
                    self.server.ack_rows.append(db.execute(
                        "SELECT id, content FROM messages WHERE session_id=? AND role='tool' "
                        "AND tool_name='mayhem' AND tool_call_id=?", (SESSION, CALL_ID)).fetchall())
                data = {"delivery_id": args["args"]["delivery_id"], "stage": "delivered", "recorded": True}
            elif args["action"] in ("sessions.close", "sessions.heartbeat"):
                data = {}
            elif self.server.scenario == "operations" and args["action"] in ("messages.status", "sessions.update_introduction"):
                _, _, data = next(step for step in OPS_STEPS if step[:2] == (args["action"], args["args"]))
                error = data == {"error": "forbidden"}
                if error:
                    data = {"code": "forbidden", "message": "private-error-sentinel"}
                else:
                    data = {**data, "resume_secret": "private-resume-sentinel"}
            else:
                self.send_error(400)
                return
            result = {"isError": error, "structuredContent": data}
        self.send_json({"jsonrpc": "2.0", "id": request["id"], "result": result})


class MCPWire(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def respond(self, status, *, media="application/json", body=b"", session_id=None):
        self.send_response(status)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(body)))
        if session_id is not None:
            self.send_header("MCP-Session-Id", session_id)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = request["method"]
        headers = tuple(self.headers.get(key) for key in ("Authorization", "MCP-Session-Id", "MCP-Protocol-Version"))
        self.server.calls.append((method, headers))
        if method == "notifications/initialized":
            self.respond(202)
            return
        packet = {"jsonrpc": "2.0", "id": request["id"]}
        if method == "initialize":
            packet["result"] = {"protocolVersion": "2025-06-18"}
            # Deliberately reuse the server ID after expiry; connection identity must still change.
            self.respond(200, body=json.dumps(packet).encode(), session_id="wire-session")
            return
        if method == "tools/list":
            packet["result"] = {"tools": [{"name": "mayhem", "inputSchema": {"oneOf": [{"properties": {
                "action": {"const": "inbox"},
                "args": {"properties": {"wait_ms": {"type": "integer", "maximum": 30000}}},
            }}]}}]}
        else:
            action = request["params"]["arguments"]["action"]
            args = request["params"]["arguments"]["args"]
            if action == "expire":
                self.respond(404)
                return
            if action == "inbox" and args.get("wait_ms"):
                self.server.poll_started.set()
                if self.server.release_poll.wait(5) and self.server.expire_poll:
                    self.respond(404)
                return
            if action == "sized":
                media = args["media"]
                packet["result"] = {"marker": "within limit"}
                body = json.dumps(packet).encode()
                if media == "text/event-stream":
                    body = b"data: " + body + b"\n\n"
                padding = b" " * (args["size"] - len(body))
                if media == "text/event-stream":
                    body = body[:-2] + padding + body[-2:]
                else:
                    body += padding
                self.respond(200, media=media, body=body)
                return
            packet["result"] = {"structuredContent": {"items": [], "action": action}}
            if action in {"mismatched-json", "mismatched-sse"}:
                packet["id"] = "another-request"
            if action in {"mismatched-sse", "sse"}:
                unrelated = {**packet, "id": "another-request", "result": {"wrong": True}}
                self.respond(200, media="text/event-stream",
                             body=f": comment\r\ndata: {json.dumps(unrelated)}\r\n\r\n"
                                  f"data: {json.dumps(packet)}\n\n".encode())
                return
        self.respond(200, body=json.dumps(packet).encode())


class MCPWireTests(unittest.TestCase):
    def setUp(self):
        from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
        from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
        from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MCPWire)
        self.addCleanup(self.server.server_close)
        self.server.calls = []
        self.server.poll_started, self.server.release_poll = Event(), Event()
        self.server.expire_poll = False
        thread = Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self.server.release_poll.set)
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.token = root / "bearer"
        self.token.touch(mode=0o600)
        self.token.write_text("wire-token\n")
        endpoint = f"http://127.0.0.1:{self.server.server_port}/mcp"
        self.client = MCPClient(StreamableHTTPTransport(endpoint, self.token))
        self.adapter = MCPAdapter(self.client)
        self.context = {"scope": {"workspace": "wire", "profile": "test"},
                        "session_id": "reader", "incarnation": 1}

    def call(self, action):
        return self.client.call_tool("mayhem", {"action": action, "args": {}, "context": self.context})

    def test_negotiation_token_rotation_and_response_correlation(self):
        from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError

        expected = {"structuredContent": {"items": [], "action": "sse"}}
        self.assertEqual(self.call("sse"), expected)
        self.assertEqual(self.server.calls, [
            ("initialize", ("Bearer wire-token", None, None)),
            ("notifications/initialized", ("Bearer wire-token", "wire-session", "2025-06-18")),
            ("tools/call", ("Bearer wire-token", "wire-session", "2025-06-18")),
        ])
        self.token.write_text("rotated-token\n")
        for action in ("mismatched-json", "mismatched-sse"):
            with self.subTest(action=action), self.assertRaisesRegex(MCPError, "^mcp_invalid_response$"):
                self.call(action)
            self.assertEqual(self.server.calls[-1][1][0], "Bearer rotated-token")

    def test_response_byte_limit_includes_sse_framing(self):
        from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError

        limit = 1_048_576
        for media in ("application/json", "text/event-stream"):
            for size in (limit - 1, limit, limit + 1):
                with self.subTest(media=media, size=size):
                    arguments = {"action": "sized", "args": {"media": media, "size": size}}
                    if size <= limit:
                        self.assertEqual(self.client.call_tool("fixture", arguments), {"marker": "within limit"})
                    else:
                        with self.assertRaisesRegex(MCPError, "^mcp_invalid_response$") as failure:
                            self.client.call_tool("fixture", arguments)
                        self.assertFalse(failure.exception.not_applied)

    def test_cancellation_before_and_during_poll_leaves_ordinary_inbox_available(self):
        from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError

        wait = self.adapter.prepare_inbox_wait(self.context, 30000)
        wait.cancel()
        with self.assertRaisesRegex(CallError, "^poll_interrupted$"):
            wait.run()
        self.assertEqual(self.server.calls, [])
        wait = self.adapter.prepare_inbox_wait(self.context, 30000)
        with ThreadPoolExecutor(max_workers=2) as executor:
            poll = executor.submit(wait.run)
            try:
                self.assertTrue(self.server.poll_started.wait(2))
                inbox = executor.submit(self.adapter.read_inbox, self.context)
                self.assertEqual(inbox.result(timeout=2)["items"], [])
                wait.cancel()
                with self.assertRaisesRegex(CallError, "^poll_interrupted$"):
                    poll.result(timeout=2)
                self.assertEqual(self.adapter.read_inbox(self.context)["items"], [])
            finally:
                self.server.release_poll.set()

    def test_late_poll_expiry_does_not_retire_replacement_session(self):
        from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
        from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError

        self.server.expire_poll = True
        wait = self.adapter.prepare_inbox_wait(self.context, 30000)
        with ThreadPoolExecutor(max_workers=2) as executor:
            poll = executor.submit(wait.run)
            try:
                self.assertTrue(self.server.poll_started.wait(2))
                with self.assertRaisesRegex(MCPError, "^mcp_session_expired$"):
                    executor.submit(self.call, "expire").result(timeout=2)
                self.assertEqual(self.adapter.read_inbox(self.context)["items"], [])
                self.server.release_poll.set()
                with self.assertRaisesRegex(CallError, "^mcp_session_expired$"):
                    poll.result(timeout=2)
                self.assertEqual(self.adapter.read_inbox(self.context)["items"], [])
                self.assertEqual([method for method, _ in self.server.calls].count("initialize"), 2)
            finally:
                self.server.release_poll.set()


class ProviderWireTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(),
                         "requires macOS sandbox-exec")
    def test_installed_hermes_provider_and_persisted_inbox(self):
        self._run_installed_hermes("inbox")

    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(),
                         "requires macOS sandbox-exec")
    def test_installed_hermes_operations_provider(self):
        self._run_installed_hermes("operations")

    def _run_installed_hermes(self, scenario):
        python = os.getenv("MAYHEM_TEST_HERMES_PYTHON")
        source = os.getenv("MAYHEM_TEST_HERMES_SOURCE")
        if not (python and source):
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE and MAYHEM_TEST_HERMES_PYTHON")
        source = Path(source).resolve()
        self.assertFalse(os.path.lexists(source / ".env"), "source dotenv defeats isolation")
        root = Path(tempfile.mkdtemp(prefix="mh-wire-", dir="/tmp")).resolve()
        success = False
        try:
            with ThreadingHTTPServer(("127.0.0.1", 0), Loopback) as server:
                server.provider, server.calls, server.timeline, server.ack_rows = [], [], [], []
                server.scenario = scenario
                home, bundled = root / "home", root / "bundled"
                server.db_uri = (home / "state.db").as_uri() + "?mode=ro"
                bundled.mkdir()
                shutil.copytree(SOURCE, home / "plugins" / "mayhem", ignore=shutil.ignore_patterns("__pycache__"))
                token = root / "bearer"
                with os.fdopen(os.open(token, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as fd:
                    fd.write("fixture-only\n")
                config = SOURCE.parents[1].joinpath("example/hermes-profile.yaml").read_text(encoding="utf-8")
                (home / "config.yaml").write_text(
                    config.replace("127.0.0.1:3000", f"127.0.0.1:{server.server_port}")
                    .replace("/absolute/path/to/fixture.bearer", str(token)), encoding="utf-8")
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "HERMES_HOME": str(home),
                       "HERMES_BUNDLED_PLUGINS": str(bundled), "HERMES_DISABLE_LAZY_INSTALLS": "1"}
                policy = (f'(version 1) (allow default) (deny file-write*) '
                          f'(allow file-write* (subpath "{root}") (literal "/dev/null")) '
                          f'(deny network-outbound (remote ip "*:*")) '
                          f'(allow network-outbound (remote ip "localhost:{server.server_port}"))')
                bootstrap = ("import runpy,sys; from pathlib import Path; sys.path.insert(0,sys.argv[1]); import hermes_bootstrap; "
                             "sys.path.append(str(Path(sys.argv[2]).resolve().parents[2] / \'src\'));"
                             "runpy.run_path(sys.argv[2])['native_probe'](int(sys.argv[3]))")
                thread = Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    completed = subprocess.run(
                        ["/usr/bin/sandbox-exec", "-p", policy, python, "-IB", "-c", bootstrap,
                         str(source), str(Path(__file__).resolve()), str(server.server_port)],
                        cwd=root, env=env, capture_output=True, text=True, timeout=120)
                finally:
                    server.shutdown()
                    thread.join(timeout=2)
                # Raw host diagnostics are private and retained only when the test fails.
                (root / "diagnostics.txt").write_text(completed.stdout + "\n" + completed.stderr)
                (root / "wire.json").write_text(json.dumps({"provider": server.provider, "mcp": server.calls,
                                                            "timeline": server.timeline}))
                self.assertEqual(completed.returncode, 0, f"native process failed; private diagnostics: {root}")
                self.assertIn("native_conversation_completed", completed.stdout)
                if scenario == "operations":
                    self._assert_ops_provider(server)
                    success = True
                    return
                # Hermes can issue an additional auxiliary title request after the turn.
                self.assertGreaterEqual(len(server.provider), 2)
                names = [tool["function"]["name"] for tool in server.provider[0]["tools"]]
                self.assertIn("mayhem", names)
                self.assertIn("mayhem_ops", names)
                self.assertIn("mayhem_topics", names)
                functions = {tool["function"]["name"]: tool["function"] for tool in server.provider[0]["tools"]}
                function = functions["mayhem"]
                probe = Path(__file__).with_name("strict_conversation_probe.py")
                schemas = {name: functions[name]["parameters"] for name in ("mayhem", "mayhem_ops", "mayhem_topics")}
                strict = subprocess.run([python, "-IB", str(probe)], input=json.dumps(schemas),
                                        text=True, capture_output=True, env=env, cwd=root, timeout=30)
                self.assertEqual(strict.returncode, 0, strict.stderr)
                description = function["description"]
                self.assertIn("request_id", description)
                self.assertIn("one-way", description)
                calls = [(name, action) for name, action, _, _ in server.calls]
                self.assertFalse(any(action.startswith("topics.") for _, action in calls))
                self.assertEqual(calls.count(("mayhem", "inbox")), 1)
                self.assertEqual(calls.count(("mayhem_ops", "sessions.register")), 1)
                registration = next(call for call in server.calls if call[:2] == ("mayhem_ops", "sessions.register"))
                inbox = next(call for call in server.calls if call[:2] == ("mayhem", "inbox"))
                self.assertEqual(registration[2]["host_kind"], "hermes")
                self.assertEqual(inbox[3]["session_id"], "fixture-binding")
                self.assertEqual(inbox[3]["incarnation"], 1)
                self.assertLess(server.timeline.index(("mayhem_ops", "sessions.register")),
                                server.timeline.index(("provider", "completion")))
                second_messages = server.provider[1]["messages"]
                results = [m for m in second_messages if m.get("role") == "tool" and m.get("tool_call_id") == CALL_ID]
                self.assertEqual(len(results), 1)
                decoded = json.loads(results[0]["content"])
                self.assertNotIn("payload_trust", decoded)
                for actual, expected in zip(decoded["items"], MIXED):
                    self.assertEqual(actual["delivery_id"], expected["delivery_id"])
                    payload = expected["payload"]
                    if isinstance(payload, dict):
                        self.assertEqual(actual["payload"], {**payload, "payload":
                                         payload["payload"].replace("@", "＠").replace("\x01", "\\u0001")})
                    else:
                        self.assertEqual(actual["payload"], payload)
                    self.assertNotIn("reply_example", actual)
                    self.assertNotIn("delivery_note", actual)
                self.assertEqual(len(decoded["items"]), 3)
                with closing(sqlite3.connect(server.db_uri, uri=True)) as db:
                    rows = db.execute("SELECT id, content FROM messages WHERE session_id=? AND role='tool' "
                                      "AND tool_name='mayhem' AND tool_call_id=?", (SESSION, CALL_ID)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(json.loads(rows[0][1]), json.loads(results[0]["content"]))
                acks = [args for name, action, args, _ in server.calls
                        if (name, action) == ("mayhem_ops", "messages.ack")]
                self.assertEqual(acks, [{"delivery_id": item["delivery_id"], "stage": "delivered", "evidence": {
                    "source": "hermes:state.db:tool-result:v1", "native_session_id": SESSION,
                    "tool_call_id": CALL_ID, "native_row_id": str(rows[0][0]),
                }} for item in MIXED])
                self.assertEqual(server.ack_rows, [rows] * len(MIXED))
                self.assertLess(server.timeline.index(("mayhem", "inbox")),
                                server.timeline.index(("mayhem_ops", "messages.ack")))
                success = True
        finally:
            if success:
                shutil.rmtree(root)
            else:
                print(f"Private failure artifacts: {root}", file=sys.stderr)

    def _assert_ops_provider(self, server):
        functions = {tool["function"]["name"]: tool["function"] for tool in server.provider[0]["tools"]}
        self.assertEqual(set(functions), {"mayhem", "mayhem_ops", "mayhem_topics"})
        self.assertFalse(any(action.startswith("topics.") for _, action, _, _ in server.calls))
        self.assertEqual(set(functions["mayhem"]["parameters"]["properties"]["action"]["enum"]),
                         {"list", "list-cwd", "list-machine", "send", "ask", "inbox", "reply", "status"})
        parameters = functions["mayhem_ops"]["parameters"]
        actions = {"messages.status", "sessions.update_introduction"}
        self.assertEqual(set(parameters["properties"]["action"]["enum"]), actions)
        self.assertEqual(set(parameters["required"]), {"action", "args"})
        args = parameters["properties"]["args"]
        shapes = args["anyOf"]
        self.assertEqual({tuple(shape["required"]) for shape in shapes}, {("message_id",), ("introduction",)})
        self.assertTrue(all(not shape["additionalProperties"] and
                            all(prop["type"] == "string" for prop in shape["properties"].values())
                            for shape in shapes))
        self.assertEqual(server.timeline[:2], [("mayhem_ops", "sessions.register"), ("provider", "completion")])
        self.assertEqual(server.timeline.count(("mayhem_ops", "sessions.register")), 1)
        forwarded = [(name, action, args, ctx) for name, action, args, ctx in server.calls if action in actions]
        scope = {"workspace": "mayhem-fixture", "profile": "roundtrip"}
        context = {"scope": scope, "session_id": "fixture-binding", "incarnation": 1}
        self.assertEqual(forwarded, [
            ("mayhem_ops", action, args, context) for action, args, result in OPS_STEPS
            if result.get("error") != "invalid_input"
        ])
        for index, (_, _, expected_result) in enumerate(OPS_STEPS):
            call_id = f"call_ops_{index}"
            result = [msg for msg in server.provider[index + 1]["messages"]
                      if msg.get("role") == "tool" and msg.get("tool_call_id") == call_id]
            self.assertEqual(len(result), 1)
            decoded, _ = json.JSONDecoder().raw_decode(result[0]["content"])
            self.assertEqual(decoded, expected_result)
            self.assertNotIn("private-", result[0]["content"])