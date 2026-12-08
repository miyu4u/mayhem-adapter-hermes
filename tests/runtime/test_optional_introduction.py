import json
import os
import sys
import types
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from mayhem_interconnect_adapter_hermes import main
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient


class OptionalIntroductionConfigTests(unittest.TestCase):
    def test_host_config_enables_client_and_registers_optional_introduction(self):
        with TemporaryDirectory() as temp:
            home = Path(temp)
            token = home / "token"
            token.write_text("fixture\n")
            token.chmod(0o600)
            constants = types.SimpleNamespace(get_hermes_home=lambda: home)
            for index, intro in enumerate((None, "", " \t\n", "  configured  ")):
                with self.subTest(introduction=intro):
                    settings = {"endpoint": "http://127.0.0.1:3000/mcp", "token_file": str(token),
                                "workspace": "w", "profile": "p", "auto_receive": False}
                    if intro is not None:
                        settings["introduction"] = intro
                    ctx = MagicMock()
                    ctx.get_config.side_effect = lambda key, default=None: settings.get(key, default)
                    with patch.dict(os.environ, {}, clear=True), \
                            patch.dict(sys.modules, {"hermes_constants": constants}), \
                            patch.object(main, "create_ink_surface"), \
                            patch.object(MCPClient, "call_tool") as broker_call:
                        main.register(ctx)
                        broker_call.assert_not_called()
                        self.assertEqual([call.args[0] for call in ctx.register_tool.call_args_list],
                                         ["mayhem", "mayhem_ops", "mayhem_topics"])
                        broker_call.side_effect = [
                            {"structuredContent": {"session_id": f"peer-{index}", "incarnation": 1,
                                                   "resume_secret": "secret"}},
                            {"structuredContent": {"items": []}},
                        ]
                        tool = ctx.register_tool.call_args_list[0].args[3]
                        self.assertEqual(json.loads(tool({"action": "list", "args": {}},
                                                         session_id=f"native-{index}")), {"items": []})
                    registration = broker_call.call_args_list[0].args[1]
                    self.assertEqual(registration["action"], "sessions.register")
                    self.assertEqual(registration["context"], {"scope": {"workspace": "w", "profile": "p"}})
                    if intro and intro.strip():
                        self.assertEqual(registration["args"]["introduction"], intro)
                    else:
                        self.assertNotIn("introduction", registration["args"])


if __name__ == "__main__":
    unittest.main()
