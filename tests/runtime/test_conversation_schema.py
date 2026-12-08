import json
import unittest
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from mayhem_interconnect_adapter_hermes.main import create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import TOOL


class ConversationSchemaTests(unittest.TestCase):
    def test_exact_argument_shapes(self):
        args = TOOL["parameters"]["properties"]["args"]
        expected = {
            (), ("cursor",), ("cwd",), ("machine_name",), ("cursor", "cwd"),
            ("cursor", "machine_name"), ("cwd", "machine_name"), ("cursor", "cwd", "machine_name"),
            ("recipient_session_id", "text"), ("request_id", "text"), ("request_id",),
        }
        actual = []
        for branch in args["anyOf"]:
            self.assertEqual(branch["type"], "object")
            self.assertIs(branch["additionalProperties"], False)
            fields = branch["properties"]
            self.assertCountEqual(branch["required"], fields.keys())
            self.assertTrue(all(schema == {"type": "string", "minLength": 1} for schema in fields.values()))
            actual.append(tuple(sorted(fields)))
        self.assertCountEqual(actual, expected)

    def test_handler_rejects_fields_from_another_action_before_binding(self):
        with TemporaryDirectory() as home:
            gateway = create_gateway(Path(home), {"workspace": "w", "profile": "p"}, "intro", None)
            for action, args in (
                ("list-cwd", {"machine_name": "host"}), ("list-cwd", {"request_id": "request"}),
                ("ask", {}), ("ask", {"request_id": "request", "text": "question"}),
                ("reply", {"recipient_session_id": "peer", "text": "answer"}),
                ("status", {"request_id": "request", "text": "extra"}),
            ):
                with self.subTest(action=action, args=args):
                    result = HermesToolsSurface(partial(gateway.submit, "tools")).handle({"action": action, "args": args}, session_id="native")
                    self.assertEqual(json.loads(result), {"error": "invalid_input"})
