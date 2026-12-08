"""IMP-HER-037: normalize the first Discord conversation request with its installed SDK."""

import importlib
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path


def check_conversation(schema):
    normalize = importlib.import_module("openai.lib._pydantic")._ensure_strict_json_schema
    validator_type = importlib.import_module("jsonschema").Draft202012Validator
    normalized = normalize(schema, path=(), root=schema)
    validator_type.check_schema(normalized)
    validator = validator_type(normalized)
    for action, args in [("list", {}), ("list-cwd", {}), ("list-machine", {}), ("inbox", {}),
                         ("ask", {"recipient_session_id": "peer", "text": "question"}),
                         ("send", {"recipient_session_id": "peer", "text": "note"}),
                         ("reply", {"request_id": "id", "text": "answer"}), ("status", {"request_id": "id"})]:
        validator.validate({"action": action, "args": args})
    for invalid in [{"action": "send", "args": {"text": "missing peer"}},
                    {"action": "list", "args": {"unknown": True}},
                    {"action": "status", "args": {"request_id": ""}},
                    {"action": "list", "args": {}, "context": {"session_id": "arbitrary"}}]:
        if validator.is_valid(invalid):
            raise AssertionError(f"unexpected Discord wire shape: {invalid}")


@unittest.skipUnless(sys.platform == "darwin", "requires installed Hermes on macOS")
class DiscordWireProgress(unittest.TestCase):
    def test_first_request_strict(self):
        fixture = importlib.import_module("test_discord_chat").DiscordChatTests()
        functions = fixture.run_chat("text", direct=True)
        self.assertIsNotNone(functions)
        self.assertEqual({name for name in functions if name.startswith("mayhem")}, {"mayhem"})
        run = subprocess.run([os.environ["MAYHEM_TEST_HERMES_PYTHON"], "-IB", Path(__file__).resolve()],
                             input=json.dumps(functions["mayhem"]["parameters"]), capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr)


if __name__ == "__main__":
    check_conversation(json.load(sys.stdin))
