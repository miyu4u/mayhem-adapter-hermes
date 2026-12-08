import concurrent.futures
import json
import stat
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mayhem_interconnect_adapter_hermes.binding import BindingError, BindingStore
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient


SCOPE = {"workspace": "team", "profile": "default"}


class Broker:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls = []
        self.sessions = {}

    def register(self, scope, args):
        with self.lock:
            self.calls.append(("sessions.register", dict(args), {"scope": dict(scope)}))
            time.sleep(0.01)
            session_id = args.get("resume_session_id") or f"session-{len(self.sessions) + 1}"
            generation = self.sessions.get(session_id, 0) + 1
            self.sessions[session_id] = generation
            return {"session_id": session_id, "incarnation": generation,
                    "resume_secret": f"private-{session_id}-{generation}"}

    def close(self, context):
        with self.lock:
            self.calls.append(("sessions.close", {}, dict(context)))
            return {}


class BindingTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name) / "bindings"
        self.broker = Broker()
        self.store = BindingStore(self.directory, SCOPE)

    def test_optional_introduction_on_registration_and_resume(self):
        for index, value in enumerate((None, "", " \t\n", "  configured  ")):
            with self.subTest(value=value):
                native = f"optional-{index}"
                self.store.get_or_register(native, value, self.broker.register)
                args = self.broker.calls[-1][1]
                if value and value.strip():
                    self.assertEqual(args["introduction"], value)
                else:
                    self.assertNotIn("introduction", args)
                self.store.invalidate(native)
                self.store.get_or_register(native, "changed", self.broker.register)
                resumed = self.broker.calls[-1][1]
                self.assertIn("resume_session_id", resumed)
                self.assertIn("resume_secret", resumed)
                self.assertNotIn("introduction", resumed)

    def test_concurrent_same_id_registers_once_and_other_id_is_separate(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            bindings = list(pool.map(lambda _: self.store.get_or_register("native-a", "hello", self.broker.register), range(24)))
        self.assertEqual(len(self.broker.calls), 1)
        self.assertTrue(all(b is bindings[0] for b in bindings))
        other = self.store.get_or_register("native-b", "hello", self.broker.register)
        self.assertNotEqual(other.session_id, bindings[0].session_id)
        self.assertEqual(bindings[0].context(SCOPE)["incarnation"], 1)
        with self.assertRaises(BindingError):
            bindings[0].context({"workspace": "other"})

    def test_resume_persists_only_private_credentials_and_rotates(self):
        self.store = BindingStore(self.directory, SCOPE, host_args={"machine_name": "bench-host"})
        first = self.store.get_or_register("native", "hello", self.broker.register)
        self.assertEqual(self.broker.calls[-1][1]["machine_name"], "bench-host")
        files = list(self.directory.iterdir())
        self.assertEqual(len(files), 1)
        self.assertEqual(stat.S_IMODE(files[0].stat().st_mode), 0o600)
        credentials = json.loads(files[0].read_text())
        self.assertEqual(set(credentials), {"resume_session_id", "resume_secret"})
        self.assertNotIn(credentials["resume_secret"], repr(first))
        restarted = BindingStore(self.directory, SCOPE, host_args={"machine_name": "different-label"})
        second = restarted.get_or_register("native", "hello", self.broker.register)
        self.assertNotIn("machine_name", self.broker.calls[-1][1])
        self.assertEqual(first.session_id, second.session_id)
        self.assertEqual(second.incarnation, 2)
        self.assertEqual(self.broker.calls[-1][1]["resume_secret"], credentials["resume_secret"])
        self.assertNotEqual(json.loads(files[0].read_text())["resume_secret"], credentials["resume_secret"])
        other_scope = BindingStore(self.directory, {"workspace": "else", "profile": "default"})
        self.assertNotEqual(other_scope.get_or_register("native", "hello", self.broker.register).session_id, first.session_id)

    def test_confirmed_close_revokes_local_credentials_but_uncertain_close_preserves_them(self):
        first = self.store.get_or_register("native", "hello", self.broker.register)
        self.store.close("native", self.broker.close)
        self.assertEqual(self.broker.calls[-1], ("sessions.close", {}, first.context(SCOPE)))
        self.assertEqual(list(self.directory.iterdir()), [])
        second = self.store.get_or_register("native", "hello", self.broker.register)
        self.assertNotEqual(second.session_id, first.session_id)
        self.assertEqual(second.incarnation, 1)
        saved = next(self.directory.iterdir()).read_bytes()
        def lost(context):
            raise OSError("connection lost")
        with self.assertRaises(OSError):
            self.store.close("native", lost)
        self.assertEqual(next(self.directory.iterdir()).read_bytes(), saved)
        third = self.store.get_or_register("native", "hello", self.broker.register)
        self.assertEqual(third.session_id, second.session_id)
        self.assertEqual(third.incarnation, 2)

    def test_rejects_wrong_logical_id_and_stale_or_invalid_generation(self):
        self.store.get_or_register("native", "hello", self.broker.register)
        self.store.invalidate("native")
        path = next(self.directory.iterdir())
        saved = path.read_bytes()
        for session_id, generation in [("wrong", 2), ("session-1", 1), ("session-1", 0), ("session-1", True)]:
            def bad(scope, args):
                return {"session_id": session_id, "incarnation": generation, "resume_secret": "rotated"}
            with self.assertRaises(BindingError):
                self.store.get_or_register("native", "hello", bad)
            self.assertEqual(path.read_bytes(), saved)

    def test_uncertain_initial_registration_never_silently_duplicates(self):
        calls = []
        def lost(scope, args):
            calls.append("sessions.register")
            raise OSError("response lost")
        with self.assertRaises(OSError):
            self.store.get_or_register("native", "hello", lost)
        with self.assertRaises(BindingError):
            self.store.get_or_register("native", "hello", self.broker.register)
        self.assertEqual(calls, ["sessions.register"])
        self.assertEqual(self.broker.calls, [])

    def test_invalidated_binding_cannot_switch_sessions_with_missing_or_replaced_credentials(self):
        self.store.get_or_register("native", None, self.broker.register)
        self.store.invalidate("native")
        path = next(self.directory.iterdir())
        path.unlink()
        with self.assertRaises(BindingError):
            self.store.get_or_register("native", None, self.broker.register)
        self.store.get_or_register("other", None, self.broker.register)
        next(self.directory.iterdir()).rename(path)
        with self.assertRaises(BindingError):
            self.store.get_or_register("native", None, self.broker.register)
        self.assertEqual(len(self.broker.calls), 2)

    def test_initial_registration_retries_only_when_the_tool_action_was_not_applied(self):
        for index, (failure, retry) in enumerate((
            ({"isError": True, "structuredContent": {"code": "forbidden"}}, True),
            ({"isError": True, "structuredContent": {"code": "invalid_input"}}, True),
            ({"isError": True, "structuredContent": {"code": "uncertain"}}, False),
            ({"isError": True, "structuredContent": {"code": "unexpected"}}, False),
            (CallError("mcp_unavailable"), False),
            ({}, False),
        )):
            with self.subTest(failure=failure):
                native = f"native-{index}"
                client = MCPClient(None)
                invoke = MCPAdapter(client).register_session
                success = {"structuredContent": {"session_id": native, "incarnation": 1, "resume_secret": "s"}}
                with patch.object(client, "call_tool", side_effect=[failure, success]) as requests:
                    with self.assertRaises(CallError):
                        self.store.get_or_register(native, None, invoke)
                    if retry:
                        self.assertEqual(self.store.get_or_register(native, None, invoke).session_id, native)
                    else:
                        with self.assertRaises(BindingError):
                            self.store.get_or_register(native, None, invoke)
                    self.assertEqual([call.args[0] for call in requests.call_args_list],
                                     ["mayhem_ops"] * (1 + retry))

    def test_insecure_credentials_are_rejected(self):
        self.store.get_or_register("native", "hello", self.broker.register)
        self.store.invalidate("native")
        next(self.directory.iterdir()).chmod(0o644)
        with self.assertRaises(BindingError):
            self.store.get_or_register("native", "hello", self.broker.register)


if __name__ == "__main__":
    unittest.main()
