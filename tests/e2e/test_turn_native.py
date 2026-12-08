"""Opt-in, sandboxed Core-to-Hermes native turn acceptance test."""

import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
import unittest


ADAPTER = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"
SENDER = "ses_turn_fixture_sender"
TARGET = "ses_turn_fixture_target"
HELD_TARGET = "ses_turn_fixture_held_target"
TEXT = "Synthetic turn input: say fixture complete."
NEXT_TEXT = "Synthetic follow-up: say fixture complete."
ANSWER = "Fixture turn complete."
TOKENS = {"sender": "fixture-sender-bearer", "worker": "fixture-worker-bearer",
          "held_worker": "fixture-held-worker-bearer", "wrong": "fixture-wrong-bearer",
          "turn_only": "fixture-turn-only-bearer"}
SCOPE = {"workspace": "team", "profile": "test"}
PHASES = {b"phase:python", b"phase:imports", b"phase:migrated", b"phase:admission", b"phase:claim",
          b"phase:provider", b"phase:terminal", b"phase:base-ready", b"phase:rpc-ready",
          b"phase:native-start", b"phase:native-return", b"phase:held", b"phase:uncertain",
          b"phase:held-return", b"phase:stable", b"phase:stopped"}


def grant(action, kind=None, relation=None, id=None):
    item = {"tool": "mayhem_ops", "action": action}
    if kind:
        item["resource"] = {"kind": kind}
        item["resource"].update({k: v for k, v in (("relation", relation), ("id", id)) if v})
    return item


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        self.server.count += 1
        if self.server.count > 3 or self.path != "/v1/chat/completions":
            self.send_error(429)
            return
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        try:
            request = json.loads(raw)
            self.server.valid = (not request.get("tools") and not request.get("functions")
                                 and [m.get("content") for m in request["messages"]
                                      if m.get("role") == "user"] == [NEXT_TEXT if self.server.count == 2 else TEXT]
                                 and not any(secret.encode() in raw for secret in self.server.secrets))
            if self.server.count == 3:
                self.server.entered.set()
                if not self.server.release.wait(20):
                    self.send_error(503)
                    return
            message = {"role": "assistant", "content": ANSWER}
            if request.get("stream"):
                chunk = {"id": "fixture", "object": "chat.completion.chunk", "created": 1,
                         "model": "fixture-model", "choices": [{"index": 0, "delta": message,
                         "finish_reason": None}]}
                end = {"id": "fixture", "object": "chat.completion.chunk", "created": 1,
                       "model": "fixture-model", "choices": [{"index": 0, "delta": {},
                       "finish_reason": "stop"}]}
                body = ("data: " + json.dumps(chunk) + "\n\ndata: " + json.dumps(end)
                        + "\n\ndata: [DONE]\n\n").encode()
                media = "text/event-stream"
            else:
                body = json.dumps({"id": "fixture", "object": "chat.completion", "created": 1,
                                   "model": "fixture-model", "choices": [{"index": 0,
                                   "message": message, "finish_reason": "stop"}],
                                   "usage": {"prompt_tokens": 1, "completion_tokens": 1,
                                             "total_tokens": 2}}).encode()
                media = "application/json"
            self.send_response(200)
            self.send_header("Content-Type", media)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            self.server.valid = False
            self.send_error(400)


def exercise(root, source, core, migration, core_port, provider_port):
    # This function runs inside sandbox-exec under the installed interpreter.
    print("phase:python", flush=True)
    sys.path.insert(0, str(source))
    import hermes_bootstrap  # noqa: F401 -- installed host bootstrap
    sys.path.insert(0, str(root))
    from fixture_adapter.connector.adapter.interface import CallError
    from fixture_adapter.connector.mcp.client import MCPClient
    from fixture_adapter.connector.mcp.transports.streamable_http import StreamableHTTPTransport
    from fixture_adapter import turn_worker
    import httpx
    from openai import OpenAI
    from run_agent import AIAgent

    def fixture_agent(text):
        endpoint = f"http://127.0.0.1:{provider_port}/v1"
        used = False

        class OneRequest(httpx.BaseTransport):
            def __init__(self):
                self.inner = httpx.HTTPTransport(retries=0, trust_env=False)

            def handle_request(self, request):
                nonlocal used
                if used or str(request.url) != endpoint + "/chat/completions" or request.method != "POST":
                    raise RuntimeError("fixture request rejected")
                used = True
                body = json.loads(request.content)
                if (body.get("tools") or body.get("functions")
                        or [item.get("content") for item in body.get("messages", ())
                            if item.get("role") == "user"] != [text]):
                    raise RuntimeError("non-fixture request rejected")
                return self.inner.handle_request(request)

            def close(self):
                self.inner.close()

        class NoToolsAgent(AIAgent):
            def _create_openai_client(self, kwargs, *, reason, shared):
                if kwargs.get("base_url") != endpoint or kwargs.get("api_key") != "fixture-provider-key":
                    raise RuntimeError("provider rejected")
                return OpenAI(base_url=endpoint, api_key="fixture-provider-key", max_retries=0, timeout=8,
                              http_client=httpx.Client(transport=OneRequest(), trust_env=False))

            def _execute_tool_calls(self, *args, **kwargs):
                raise RuntimeError("tool execution prohibited")

        agent = NoToolsAgent(base_url=endpoint, api_key="fixture-provider-key", provider="custom",
                             api_mode="chat_completions", model="fixture-model", enabled_toolsets=[],
                             max_iterations=1, run_budget_seconds=10, quiet_mode=True,
                             skip_memory=True, skip_context_files=True,
                             skip_background_review=True, ephemeral_system_prompt="Isolated fixture turn.")
        agent.tools = []
        agent.valid_tool_names = set()
        return agent

    print("phase:imports", flush=True)

    db_path = root / "core.sqlite"
    env = os.environ.copy()
    env.update(DATABASE_URL="sqlite://" + str(db_path) + "?mode=rwc",
               MAYHEM_BIND=f"127.0.0.1:{core_port}",
               MAYHEM_CREDENTIALS_FILE=str(root / "credentials.json"))
    generic = grant("rpc.request", "session", "rpc_requester")
    turn = grant("turn.invoke", "session", id=TARGET)
    held_turn = grant("turn.invoke", "session", id=HELD_TARGET)
    status = grant("rpc.status", "request", "rpc_party")
    cancel = grant("rpc.cancel", "request", "rpc_sender")
    worker_grants = [grant("messages.read", "session", "own_session"),
                     grant("rpc.report", "request", "rpc_target")]
    credentials = {"credentials": [
        {"token": TOKENS["sender"], "principal": "sender", "grants": [
            {"scope": SCOPE, "invoke": [generic, turn, held_turn, status, cancel]}]},
        {"token": TOKENS["wrong"], "principal": "sender", "grants": [
            {"scope": SCOPE, "invoke": [generic, held_turn]}]},
        {"token": TOKENS["turn_only"], "principal": "sender", "grants": [
            {"scope": SCOPE, "invoke": [turn]}]},
        {"token": TOKENS["worker"], "principal": "turn-worker", "grants": [
            {"scope": SCOPE, "invoke": worker_grants}]},
        {"token": TOKENS["held_worker"], "principal": "held-worker", "grants": [
            {"scope": SCOPE, "invoke": worker_grants}]},
    ]}
    def private(path, data):
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            f.write(data)
    private(root / "credentials.json", json.dumps(credentials))
    for name, token in TOKENS.items():
        private(root / name, token + "\n")
    with open(root / "migration.log", "wb") as log:
        completed = subprocess.run([str(migration), "up"], env=env, cwd=root, stdin=subprocess.DEVNULL,
                                   stdout=log, stderr=subprocess.STDOUT, timeout=15)
    assert completed.returncode == 0, "migration"
    print("phase:migrated", flush=True)
    now = int(time.time() * 1000)
    with sqlite3.connect(db_path) as db:
        assert db.execute("SELECT 1 FROM seaql_migrations LIMIT 1").fetchone()
        db.execute("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (?,?,?)", (now, now, "team"))
        for key, principal, host, caps in [(SENDER, "sender", "OMP", []),
                                           (TARGET, "turn-worker", "HERMES", ["turn.invoke"]),
                                           (HELD_TARGET, "held-worker", "HERMES", ["turn.invoke"])]:
            db.execute("INSERT INTO sessions (_created_at,_updated_at,session_key,principal,ref_workspace_id,"
                       "profile,host_kind,capabilities,incarnation,status,last_heartbeat_at,expires_at,"
                       "introduction,introduction_updated_at) VALUES (?,?,?,?,1,?,?,?,?,?,?,?,?,?)",
                       (now, now, key, principal, "test", host, json.dumps(caps), 1, "ONLINE", now,
                        now + 3600000, "Synthetic fixture introduction.", now))
        db.execute("INSERT INTO resources (_created_at,_updated_at,ref_workspace_id,profile,"
                   "resource_key,ref_owner_session_id,owner_principal,owner_incarnation,expires_at,fencing_token)"
                   " SELECT ?,?,ref_workspace_id,profile,'fixture/turn',id,principal,incarnation,expires_at,7"
                   " FROM sessions WHERE session_key=?", (now, now, TARGET))
    endpoint = f"http://127.0.0.1:{core_port}/mcp"
    def connect(token):
        return MCPClient(StreamableHTTPTransport(endpoint, root / token))

    def rpc(client, action, arguments, context):
        result = client.call_tool("mayhem_ops", {
            "action": action, "args": arguments, "context": context,
        })
        data = result.get("structuredContent")
        if not isinstance(data, dict):
            raise CallError("mcp_invalid_response")
        if result.get("isError") is True:
            code = data.get("code")
            raise CallError(code if code in {"invalid_input", "forbidden", "not_found"} else "mcp_action_rejected")
        return data

    sender = connect("sender")
    wrong = connect("wrong")
    turn_only = connect("turn_only")
    client = connect("worker")
    held_client = connect("held_worker")
    def worker_invoke(action, arguments, context):
        return rpc(client, action, arguments, context)
    worker_context = {"scope": SCOPE, "session_id": TARGET, "incarnation": 1}
    held_context = {"scope": SCOPE, "session_id": HELD_TARGET, "incarnation": 1}
    sender_binding = {"scope": SCOPE, "session_id": SENDER, "incarnation": 1}
    sender_context = sender_binding | {"idempotency_key": "fixture-turn-request"}
    args = {"target_session_id": TARGET, "operation": "turn.invoke", "payload": {"text": TEXT},
            "deadline_ms": now + 300000,
            "lease": {"resource_key": "fixture/turn", "fencing_token": 7}}
    proc = None
    log = open(root / "core.log", "wb")
    def start(*flags):
        p = subprocess.Popen([str(core), *flags], env=env, cwd=root,
                             stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if p.poll() is not None:
                break
            connection = http.client.HTTPConnection("127.0.0.1", core_port, timeout=.2)
            try:
                connection.request("GET", "/ready")
                response = connection.getresponse()
                if response.status == 200:
                    return p
            except (OSError, http.client.HTTPException):
                pass
            finally:
                connection.close()
            time.sleep(.05)
        p.terminate()
        p.wait(timeout=3)
        raise AssertionError("core readiness")
    def stop(p):
        p.terminate()
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=3)
    def rejected(call, expected):
        try:
            call()
        except CallError as error:
            assert error.code == expected, (error.code, expected)
            return
        raise AssertionError("expected rejection")
    with ThreadingHTTPServer(("127.0.0.1", provider_port), Provider) as provider:
        provider.count, provider.valid, provider.secrets = 0, False, list(TOKENS.values())
        provider.entered, provider.release = Event(), Event()
        thread = Thread(target=provider.serve_forever, daemon=True)
        thread.start()
        try:
            proc = start()
            print("phase:base-ready", flush=True)
            rejected(lambda: rpc(sender, "rpc.request", args, sender_context), "invalid_input")
            stop(proc)
            proc = None
            sender = connect("sender")
            proc = start("--rpc-operations")
            print("phase:rpc-ready", flush=True)
            for unauthorized in (wrong, turn_only):
                rejected(lambda: rpc(unauthorized, "rpc.request", args, sender_context), "forbidden")
            with sqlite3.connect(db_path) as db:
                db.execute("UPDATE sessions SET capabilities=? WHERE session_key=?", (json.dumps(["turn.invoke.other"]), TARGET))
            rejected(lambda: rpc(sender, "rpc.request", args, sender_context), "mcp_action_rejected")
            with sqlite3.connect(db_path) as db:
                db.execute("UPDATE sessions SET capabilities=? WHERE session_key=?", (json.dumps(["turn.invoke"]), TARGET))
            wrong_lease = args | {"lease": {"resource_key": "fixture/turn", "fencing_token": 6}}
            rejected(lambda: rpc(sender, "rpc.request", wrong_lease, sender_context), "mcp_action_rejected")
            with sqlite3.connect(db_path) as db:
                assert db.execute("SELECT count(*) FROM messages").fetchone() == (0,)
                assert db.execute("SELECT count(*) FROM deliveries").fetchone() == (0,)
            print("phase:admission", flush=True)
            accepted = rpc(sender, "rpc.request", args, sender_context)
            request_id = accepted["request_id"]
            assert accepted["status"] == "accepted"
            following = rpc(sender, "rpc.request", args | {"payload": {"text": NEXT_TEXT}},
                                    sender_binding | {"idempotency_key": "fixture-following-turn"})
            assert following["status"] == "accepted" and following["request_id"] != request_id
            claim_args = {"request_id": request_id, "report": {"kind": "running"}}
            rejected(lambda: worker_invoke("rpc.status", {"request_id": request_id}, worker_context), "forbidden")
            rejected(lambda: rpc(held_client, "rpc.report", claim_args, worker_context), "not_found")
            rejected(lambda: rpc(held_client, "rpc.report", claim_args, held_context), "forbidden")
            assert rpc(sender, "rpc.status", {"request_id": request_id},
                               sender_binding)["status"] == "accepted"
            observed = {}
            def invoke(action, arguments, context):
                result = worker_invoke(action, arguments, context)
                if action == "rpc.report" and arguments["report"]["kind"] == "running":
                    assert result["request_id"] == request_id and result["status"] == "running"
                    assert result["claimed"] is True
                    proof = result["claim_proof"]
                    observed["proof"] = proof
                    provider.secrets.append(proof)
                    loser = worker_invoke("rpc.report", {"request_id": request_id,
                                         "report": {"kind": "running"}}, context)
                    assert loser["request_id"] == request_id and loser["status"] == "running"
                    assert loser["claimed"] is False and "claim_proof" not in loser
                    bad = "0" * 64 if proof != "0" * 64 else "1" * 64
                    rejected(lambda: worker_invoke("rpc.report", {"request_id": request_id,
                             "report": {"kind": "result", "result": "wrong"}, "claim_proof": bad}, context), "forbidden")
                    assert provider.count == 0, "wrong proof"
                    with sqlite3.connect(db_path) as db:
                        digest, state = db.execute("SELECT claim_proof_digest,claim_state FROM messages WHERE request_key=?", (request_id,)).fetchone()
                    assert state == "CLAIMED" and digest == hashlib.sha256(
                        b"mayhem:turn-claim:v1:" + bytes.fromhex(proof)).digest()
                    print("phase:claim", flush=True)
                return result
            agent = fixture_agent(TEXT)
            try:
                turn_worker.run_once(invoke=invoke, context=worker_context,
                                     run_conversation=agent.run_conversation)
            finally:
                agent.close()
            assert "proof" in observed, "claim"
            assert provider.count == 1 and provider.valid, "provider"
            print("phase:provider", flush=True)
            final = rpc(sender, "rpc.status", {"request_id": request_id}, sender_binding)
            assert final["status"] == "succeeded" and final["result"] == ANSWER, "completion"
            assert observed["proof"] not in json.dumps(final), "status disclosure"
            with sqlite3.connect(db_path) as db:
                row = db.execute("SELECT rpc_status,result,claim_proof_digest FROM messages WHERE request_key=?", (request_id,)).fetchone()
            assert row[0] == "SUCCEEDED" and json.loads(row[1]) == ANSWER
            assert row[2] == hashlib.sha256(
                b"mayhem:turn-claim:v1:" + bytes.fromhex(observed["proof"])).digest()
            assert not ({"claim_proof", "claim_proof_digest"} & final.keys())
            print("phase:terminal", flush=True)
            next_status = {"request_id": following["request_id"]}
            assert rpc(sender, "rpc.status", next_status, sender_binding)["status"] == "accepted"
            agent = fixture_agent(NEXT_TEXT)
            try:
                turn_worker.run_once(invoke=worker_invoke, context=worker_context,
                                     run_conversation=agent.run_conversation)
                assert provider.count == 2 and provider.valid
                completed = rpc(sender, "rpc.status", next_status, sender_binding)
                assert completed["status"] == "succeeded" and completed["result"] == ANSWER
                turn_worker.run_once(invoke=worker_invoke, context=worker_context,
                                     run_conversation=agent.run_conversation)
                assert provider.count == 2, "duplicate execution"
            finally:
                agent.close()
            assert rpc(sender, "rpc.status", {"request_id": request_id}, sender_binding) == final
            cancelled = rpc(sender, "rpc.request", args,
                                    sender_binding | {"idempotency_key": "fixture-cancel-before-claim"})
            cancelled_id = {"request_id": cancelled["request_id"]}
            assert rpc(sender, "rpc.cancel", cancelled_id, sender_binding)["status"] == "cancel_requested"
            unexpected = []
            def unexpected_turn(*, user_message):
                unexpected.append(user_message)
            turn_worker.run_once(invoke=worker_invoke, context=worker_context, run_conversation=unexpected_turn)
            assert rpc(sender, "rpc.status", cancelled_id, sender_binding)["status"] == "cancelled"
            assert not unexpected and provider.count == 2
            log.flush()
            secrets = [observed["proof"], row[2].hex(), *TOKENS.values()]
            assert all(secret.encode() not in (root / "core.log").read_bytes()
                       for secret in secrets), "log disclosure"
            sys.stdout.flush()
            sys.stderr.flush()
            assert all(secret.encode() not in (root / "host.log").read_bytes()
                       for secret in secrets), "host log disclosure"

            # A second isolated recipient has only one inbox request. Hold the
            # actual provider response after the claim so cancellation cannot
            # be mistaken for a stopped native worker.
            held_sender_context = sender_binding | {"idempotency_key": "fixture-held-turn"}
            held_args = {"target_session_id": HELD_TARGET, "operation": "turn.invoke",
                         "payload": {"text": TEXT}, "deadline_ms": int(time.time() * 1000) + 5000}
            accepted = rpc(sender, "rpc.request", held_args, held_sender_context)
            held_id = accepted["request_id"]
            assert accepted["status"] == "accepted"
            def counts():
                with sqlite3.connect(db_path) as db:
                    return tuple(db.execute("SELECT (SELECT count(*) FROM messages), "
                                            "(SELECT count(*) FROM deliveries)").fetchone())
            business_counts = counts()
            native_returned = Event()
            held_observed = {}
            def held_invoke(action, arguments, context):
                if action == "rpc.report" and arguments["report"]["kind"] == "result":
                    held_observed["late_report"] = True
                    held_observed["result"] = arguments["report"]["result"]
                return rpc(held_client, action, arguments, context)
            held_agent = fixture_agent(TEXT)
            def held_worker():
                try:
                    turn_worker.run_once(invoke=held_invoke, context=held_context,
                                         run_conversation=held_agent.run_conversation)
                finally:
                    native_returned.set()
            worker = Thread(target=held_worker, daemon=True)
            worker.start()
            try:
                assert provider.entered.wait(15), "held provider not reached"
                assert provider.count == 3 and provider.valid and worker.is_alive()
                assert not native_returned.is_set(), "native unexpectedly returned"
                pending = rpc(sender, "rpc.cancel", {"request_id": held_id}, sender_binding)
                assert pending["status"] == "cancel_requested"
                turn_worker.run_once(invoke=held_invoke, context=held_context, run_conversation=unexpected_turn)
                assert not unexpected and provider.count == 3
                assert worker.is_alive() and not native_returned.is_set(), "cancel is not a stop"
                assert rpc(sender, "rpc.status", {"request_id": held_id},
                                   sender_binding)["status"] == "cancel_requested"
                assert counts() == business_counts
                print("phase:held", flush=True)
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    final_held = rpc(sender, "rpc.status", {"request_id": held_id},
                                             sender_binding)
                    if final_held["status"] == "uncertain":
                        break
                    time.sleep(.1)
                assert final_held["status"] == "uncertain", "deadline reconciliation"
                assert worker.is_alive() and not native_returned.is_set()
                assert counts() == business_counts
                print("phase:uncertain", flush=True)
                with sqlite3.connect(db_path) as db:
                    stable = db.execute("SELECT rpc_status,_version,result,completed_at FROM messages "
                                        "WHERE request_key=?", (held_id,)).fetchone()
                assert stable[0] == "UNCERTAIN" and stable[2] is None and stable[3] is None
                time.sleep(2.2)
                replay = rpc(sender, "rpc.request", held_args, held_sender_context)
                assert replay["request_id"] == held_id and replay["status"] == "uncertain"
                turn_worker.run_once(invoke=held_invoke, context=held_context,
                                     run_conversation=held_agent.run_conversation)
                with sqlite3.connect(db_path) as db:
                    after = db.execute("SELECT rpc_status,_version,result,completed_at FROM messages "
                                       "WHERE request_key=?", (held_id,)).fetchone()
                assert after == stable and counts() == business_counts and provider.count == 3
                assert worker.is_alive() and not native_returned.is_set()
                print("phase:stable", flush=True)
            finally:
                provider.release.set()
                worker.join(timeout=15)
                if not worker.is_alive():
                    held_agent.close()
            assert not worker.is_alive() and native_returned.is_set(), "native worker did not return"
            assert provider.count == 3 and provider.valid
            assert held_observed.get("result") == ANSWER
            assert held_observed.get("late_report") is True
            print("phase:held-return", flush=True)
            late = rpc(sender, "rpc.status", {"request_id": held_id}, sender_binding)
            assert late["status"] == "succeeded" and late["result"] == ANSWER
            assert counts() == business_counts and provider.count == 3
        finally:
            if proc is not None:
                stop(proc)
            log.close()
            provider.shutdown()
            thread.join(timeout=3)
            print("phase:stopped", flush=True)
    print("native turn: provider=3 initial_succeeded=2 uncertain=1 late_succeeded=1")


class NativeTurnTest(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(),
                         "requires macOS sandbox-exec")
    def test_native_turn(self):
        names = ("HERMES_SOURCE", "HERMES_PYTHON", "CORE", "MIGRATION")
        if not all(os.environ.get("MAYHEM_TEST_" + name) for name in names):
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE, MAYHEM_TEST_HERMES_PYTHON, MAYHEM_TEST_CORE and MAYHEM_TEST_MIGRATION")
        source = Path(os.environ["MAYHEM_TEST_HERMES_SOURCE"]).resolve()
        # Keep a venv interpreter's symlink: resolving it can bypass pyvenv.cfg.
        python = Path(os.path.abspath(os.environ["MAYHEM_TEST_HERMES_PYTHON"]))
        core = Path(os.environ["MAYHEM_TEST_CORE"]).resolve()
        migration = Path(os.environ["MAYHEM_TEST_MIGRATION"]).resolve()
        self.assertFalse(os.path.lexists(source / ".env"), "source dotenv defeats isolation")
        with tempfile.TemporaryDirectory(prefix="mayhem-turn-", dir="/tmp") as scratch:
            root = Path(scratch).resolve()
            python_base = Path(subprocess.check_output(
                [str(python), "-IB", "-c", "import sys; print(sys.base_prefix)"],
                env={"HOME": str(root), "PATH": os.defpath}, cwd=root,
                text=True, timeout=5,
            ).strip())
            (root / "hermes").mkdir()
            (root / "bundled").mkdir()
            shutil.copytree(ADAPTER, root / "fixture_adapter", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            with socket.socket() as a, socket.socket() as b:
                a.bind(("127.0.0.1", 0))
                b.bind(("127.0.0.1", 0))
                core_port, provider_port = a.getsockname()[1], b.getsockname()[1]
            (root / "hermes" / "config.yaml").write_text(
                "agent:\n  environment_probe: false\n  api_max_retries: 1\n  auto_recovery_cycles: 0\n"
                "auxiliary:\n  title_generation:\n    enabled: false\n"
                "model:\n  default: fixture-model\n  provider: custom\n  context_length: 131072\n"
                f"  base_url: http://127.0.0.1:{provider_port}/v1\n",
                encoding="utf-8",
            )
            env = {"PATH": os.defpath, "HOME": str(root), "USERPROFILE": str(root), "TMPDIR": str(root),
                   "HERMES_HOME": str(root / "hermes"), "HERMES_BUNDLED_PLUGINS": str(root / "bundled"),
                   "HERMES_DISABLE_LAZY_INSTALLS": "1", "PYTHONDONTWRITEBYTECODE": "1",
                   "XDG_CONFIG_HOME": str(root), "XDG_CACHE_HOME": str(root), "XDG_DATA_HOME": str(root),
                   "XDG_STATE_HOME": str(root)}
            operator_home = str(Path.home().resolve())
            # Permit the supplied checkout and interpreter environment, not the operator profile.
            allowed = [source, python.parent.parent, python_base, python_base.resolve(), ADAPTER]
            self.assertTrue(all(str(p) != operator_home and str(p) != "/" for p in allowed), "overbroad input path")
            quote = lambda p: json.dumps(str(p))
            policy = ("(version 1) (allow default) (deny file-write*) "
                      f"(allow file-write* (subpath {quote(root)}) (literal \"/dev/null\")) "
                      f"(deny file-read* (subpath {quote(operator_home)})) "
                      + " ".join(f"(allow file-read* (subpath {quote(p)}))" for p in allowed)
                      + " ".join(f" (allow file-read* (literal {quote(p)}))"
                                 for p in (core, migration, Path(__file__).resolve()))
                      + " (deny process-exec) "
                      + " ".join(f"(allow process-exec (literal {quote(p)}))"
                                 for p in (python.resolve(), core, migration))
                      + ' (deny mach-lookup (global-name "com.apple.securityd")'
                      + ' (global-name "com.apple.secd")) '
                      + " (deny network-outbound (remote ip \"*:*\")) "
                      + " ".join(f'(allow network-outbound (remote ip "localhost:{port}"))'
                                 for port in (core_port, provider_port)))
            bootstrap = ("import runpy,sys; m=runpy.run_path(sys.argv[1]); "
                         "m['exercise'](__import__('pathlib').Path(sys.argv[2]), "
                         "__import__('pathlib').Path(sys.argv[3]), __import__('pathlib').Path(sys.argv[4]), "
                         "__import__('pathlib').Path(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7]))")
            with open(root / "host.log", "wb") as host_log:
                process = subprocess.Popen(
                    ["/usr/bin/sandbox-exec", "-p", policy, str(python), "-IB", "-c", bootstrap,
                     str(Path(__file__).resolve()), str(root), str(source), str(core), str(migration),
                     str(core_port), str(provider_port)], cwd=root, env=env, stdin=subprocess.DEVNULL,
                    stdout=host_log, stderr=subprocess.STDOUT, start_new_session=True)
                timed_out = False
                try:
                    process.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    timed_out = True
                finally:
                    # Only this fixture's explicitly created process group is signalled.
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    if process.poll() is None:
                        process.wait()
            # Do not emit child output or tracebacks: they may contain private values.
            output = (root / "host.log").read_bytes()
            phases = [line.decode("ascii") for line in output.splitlines() if line in PHASES]
            failure_types = [line.split(b":", 1)[0].decode("ascii") for line in output.splitlines()
                             if re.match(rb"^(AssertionError|[A-Za-z]+(?:Error|Exception)):", line)]
            missing_modules = re.findall(rb"^ModuleNotFoundError: No module named '([a-zA-Z0-9_.]+)'$",
                                         output, re.MULTILINE)
            self.assertFalse(timed_out, f"isolated native fixture timed out: {phases}")
            self.assertEqual(process.returncode, 0,
                             f"isolated native fixture failed: {phases} {failure_types} {missing_modules}")
            self.assertIn(b"native turn: provider=3 initial_succeeded=2 uncertain=1 late_succeeded=1", output)
