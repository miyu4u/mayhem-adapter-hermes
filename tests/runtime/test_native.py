"""Opt-in native Hermes loader/API/SQLite test with a scripted loopback MCP peer."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest


SOURCE = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"


def native_probe():
    from hermes_cli.plugins import get_plugin_manager
    from hermes_constants import get_hermes_home
    from mayhem_interconnect_adapter_hermes.session import LegacySessionAdapter, SessionAdapter, SessionStorage
    from model_tools import get_tool_definitions, handle_function_call
    from tools.registry import registry

    manager = get_plugin_manager()
    manager.discover_and_load()
    definitions = get_tool_definitions(enabled_toolsets=["mayhem"], quiet_mode=True)
    assert {definition["function"]["name"] for definition in definitions} == {
        "mayhem", "mayhem_ops", "mayhem_topics",
    }, definitions
    assert registry.get_entry("mayhem", scope=manager.scope_key) is not None
    home = get_hermes_home().resolve()
    bindings = home / "mayhem" / "bindings"

    def call(action, args, session, call_id):
        return json.loads(handle_function_call(
            "mayhem", {"action": action, "args": args}, session_id=session, tool_call_id=call_id,
            enabled_toolsets=["mayhem"],
        ))

    same, other = "probe_native_1", "probe_native_2"
    with SessionStorage(LegacySessionAdapter(), SessionAdapter()) as transcript:
        transcript.create_session(same, "cli")
        transcript.create_session(other, "cli")
        assert call("list", {}, same, "missing-token") == {"error": "invalid_bearer_file"}
        token_file = home.parents[1] / "bearer"
        token_file.write_text("fixture-only\n")
        token_file.chmod(0o644)
        assert call("list", {}, same, "insecure-token") == {"error": "invalid_bearer_file"}
        token_file.chmod(0o600)
        assert call("list", {}, same, "handshake-down") == {"error": "mcp_unavailable"}
        manager.invoke_hook("on_session_start", session_id=same)
        result = call("inbox", {}, same, "call-inbox")
        assert result == {"items": [{"delivery_id": "dly-scripted", "payload": "synthetic body"}]}, result
        manager.invoke_hook("on_session_end", session_id=same)
        assert not list(bindings.glob("*.receipts.json"))
        for conversation, call_id, data in (
            (other, "call-inbox", result),
            (same, "other-call", result),
            (same, "call-inbox", {"items": [{"delivery_id": "different-delivery"}]}),
        ):
            transcript.append_message(conversation, "tool", content=json.dumps(data),
                                      tool_name="mayhem", tool_call_id=call_id)
            manager.invoke_hook("on_session_end", session_id=same)
            assert not list(bindings.glob("*.receipts.json"))
        # Keep the DB append-only and use another explicit call for the positive case.
        result = call("inbox", {}, same, "call-persisted")
        row = transcript.append_message(same, "tool", content=json.dumps(result),
                                        tool_name="mayhem", tool_call_id="call-persisted")
        manager.invoke_hook("on_session_end", session_id=same)
        journal, = bindings.glob("*.receipts.json")
        assert json.loads(journal.read_text()) == [[
            "fixture-binding-1", "call-persisted", "dly-scripted", str(row), "hermes:state.db:tool-result:v1",
        ]], "lost ACK must preserve the exact witness"
        manager.invoke_hook("pre_llm_call", session_id=same)
        assert not journal.exists(), "matching ACK replay must clear its pending record"
        result = call("reply", {"request_id": "req-scripted", "text": "synthetic reply"}, same, "reply-call")
        assert result == {"request_id": "req-scripted", "status": "succeeded"}
        result = call("ask", {"recipient_session_id": "synthetic-peer", "text": "recover me"}, same, "ask-1")
        assert result == {"request_id": "req-recovered", "status": "accepted"}, result
        result = call("ask", {"recipient_session_id": "synthetic-peer", "text": "ambiguous"}, same, "ask-2")
        assert result == {"error": "uncertain"}
        assert call("list", {}, other, "list-other") == {"items": []}
        manager.invoke_hook("on_session_finalize", session_id=same)
    print("native_loader_tool_selection_middleware_and_session_store_verified")


class ScriptedMcp(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        if self.path != "/mcp" or self.headers.get("Authorization") != "Bearer fixture-only":
            self.send_error(403)
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = request["method"]
        if method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            self.server.handshakes += 1
            if self.server.handshakes == 1:
                self.send_error(503)
                return
            result = {"protocolVersion": "2025-03-26", "capabilities": {}, "serverInfo": {"name": "scripted"}}
        else:
            params = request["params"]
            arguments = params["arguments"]
            action = arguments["action"]
            context = arguments["context"]
            self.server.calls.append((params["name"], action, arguments["args"], context))
            if action == "sessions.register":
                self.server.registrations += 1
                data = {"session_id": f"fixture-binding-{self.server.registrations}",
                        "incarnation": 1, "resume_secret": "private-resume-sentinel"}
            elif action == "inbox":
                data = {"items": [{"delivery_id": "dly-scripted", "payload": "synthetic body",
                                   "resume_secret": "private-resume-sentinel"}]}
            elif action == "reply":
                data = {"request_id": arguments["args"]["request_id"], "status": "succeeded"}
            elif action == "ask":
                # No successful tool response reaches the adapter for this attempt.
                self.send_response(502)
                self.end_headers()
                return
            elif action == "rpc.lookup":
                data = ({"outcome": "found", "record": {"request_id": "req-recovered", "status": "accepted"}}
                        if arguments["args"]["payload"] == "recover me" else {"outcome": "ambiguous"})
            elif action == "messages.ack":
                delivery = arguments["args"]["delivery_id"]
                if delivery not in self.server.acknowledged:
                    self.server.acknowledged.add(delivery)
                    self.send_response(502)  # commit occurred; the response was lost
                    self.end_headers()
                    return
                data = {"delivery_id": delivery, "stage": "delivered", "recorded": False}
            elif action == "sessions.close":
                data = {}
            else:
                data = {"items": []}
            result = {"isError": False, "structuredContent": data}
        response = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


class HermesNativeTests(unittest.TestCase):
    def test_plugin_doctor_without_profile_settings(self):
        python = os.getenv("MAYHEM_TEST_HERMES_PYTHON")
        source = os.getenv("MAYHEM_TEST_HERMES_SOURCE")
        if not (python and source):
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE and MAYHEM_TEST_HERMES_PYTHON")
        self.assertFalse(os.path.lexists(Path(source) / ".env"), "Hermes source dotenv would defeat isolation")
        with TemporaryDirectory() as temp:
            run = subprocess.run(
                [python, "-B", "-m", "hermes_cli.main", "plugins", "doctor", "--ci", str(SOURCE)],
                cwd=temp, env={"PATH": os.defpath, "HOME": temp, "HERMES_HOME": str(Path(temp) / ".hermes"),
                               "PYTHONPATH": source, "HERMES_DISABLE_LAZY_INSTALLS": "1"},
                text=True, capture_output=True, timeout=30,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertNotIn("WARN:", run.stdout + run.stderr)

    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(),
                         "requires macOS sandbox-exec")
    def test_scoped_loader_and_explicit_inbox_persistence(self):
        python = os.getenv("MAYHEM_TEST_HERMES_PYTHON")
        source = os.getenv("MAYHEM_TEST_HERMES_SOURCE")
        if not (python and source):
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE and MAYHEM_TEST_HERMES_PYTHON")
        source = Path(source).resolve()
        self.assertFalse(os.path.lexists(source / ".env"), "Hermes source dotenv would defeat isolation")
        with TemporaryDirectory(prefix="mh-hermes-", dir="/tmp") as temp, \
                ThreadingHTTPServer(("127.0.0.1", 0), ScriptedMcp) as server:
            root = Path(temp).resolve()
            home = root / "profiles" / "hermes"
            bundled = root / "bundled"
            bundled.mkdir()
            shutil.copytree(SOURCE, home / "plugins" / "mayhem", ignore=shutil.ignore_patterns("__pycache__"))
            token_file = root / "bearer"
            yaml = SOURCE.parents[1].joinpath("example/hermes-profile.yaml").read_text(encoding="utf-8")
            (home / "config.yaml").write_text(
                yaml.replace("127.0.0.1:3000", f"127.0.0.1:{server.server_port}")
                .replace("/absolute/path/to/fixture.bearer", str(token_file)), encoding="utf-8",
            )
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "HERMES_HOME": str(home),
                   "HERMES_BUNDLED_PLUGINS": str(bundled), "HERMES_DISABLE_LAZY_INSTALLS": "1"}
            policy = (
                f'(version 1) (allow default) (deny file-write*) '
                f'(allow file-write* (subpath "{root}") (literal "/dev/null")) '
                f'(deny network-outbound (remote ip "*:*")) '
                f'(allow network-outbound (remote ip "localhost:{server.server_port}"))'
            )
            bootstrap = (
                "import runpy, sys; from pathlib import Path; sys.path.insert(0,sys.argv[1]); import hermes_bootstrap; "
                "sys.path.append(str(Path(sys.argv[2]).resolve().parents[2] / \'src\'));"
                "runpy.run_path(sys.argv[2])['native_probe']()"
            )
            server.calls, server.registrations, server.handshakes, server.acknowledged = [], 0, 0, set()
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                completed = subprocess.run(
                    ["/usr/bin/sandbox-exec", "-p", policy, python, "-IB", "-c",
                     bootstrap, source, Path(__file__).resolve()], cwd=root, env=env,
                    capture_output=True, text=True, timeout=60,
                )
            finally:
                server.shutdown()
                thread.join(timeout=2)
            self.assertNotIn("private-resume-sentinel", completed.stdout + completed.stderr)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertIn("native_loader_tool_selection_middleware_and_session_store_verified", completed.stdout)
            self.assertEqual(server.handshakes, 2)
            self.assertEqual(server.registrations, 2)
            self.assertEqual([call[1] for call in server.calls], [
                "sessions.register", "inbox", "inbox", "messages.ack", "messages.ack", "reply",
                "ask", "rpc.lookup", "ask", "rpc.lookup", "sessions.register", "list", "sessions.close",
            ])
            self.assertEqual(server.calls[0][2]["introduction"], "I am a Hermes review session.")
            self.assertEqual(server.calls[0][3]["scope"], {"workspace": "mayhem-fixture", "profile": "roundtrip"})
            self.assertEqual(server.calls[1][3]["session_id"], server.calls[3][3]["session_id"])
            self.assertEqual(server.calls[3], server.calls[4])
            evidence = server.calls[3][2]["evidence"]
            self.assertEqual(evidence["tool_call_id"], "call-persisted")
            self.assertEqual(evidence["native_session_id"], "probe_native_1")
            self.assertNotIn("synthetic body", json.dumps(evidence))
            self.assertNotEqual(server.calls[1][3]["session_id"], server.calls[11][3]["session_id"])
            for ask, lookup in ((6, 7), (8, 9)):
                self.assertEqual(server.calls[ask][3], server.calls[lookup][3])
                self.assertNotIn("deadline_ms", server.calls[lookup][2])
            self.assertNotEqual(server.calls[6][3]["idempotency_key"], server.calls[8][3]["idempotency_key"])