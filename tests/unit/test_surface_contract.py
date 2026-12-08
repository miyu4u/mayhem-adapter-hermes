"""The native host supplies route and call identity at the submit boundary."""

import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID

from mayhem_interconnect_adapter_hermes.surface.discord.chat import register_chat
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import (
    TOOL,
    HermesToolsSurface,
    conversation_arguments,
    render_result,
)
from mayhem_interconnect_adapter_hermes.surface.ink import InkSurface
from mayhem_interconnect_adapter_hermes.surface.interface import MayhemResult


class SurfaceContractTests(unittest.TestCase):
    def test_tool_submits_the_middleware_call_id_and_filters_the_result(self):
        submit = Mock(return_value=MayhemResult({"message_id": "M", "delivery_id": "D", "token": "private"}))
        tool = HermesToolsSurface(submit)
        args = {"action": "send", "args": {"recipient_session_id": "peer", "text": "hello"}}
        result = tool.around_tool("mayhem", "native", "actual", lambda: tool.handle(
            args, session_id="native", tool_call_id="other"))
        request = submit.call_args.args[0]
        self.assertEqual((request.action, request.native_session, request.call_id), ("send", "native", "actual"))
        self.assertEqual(request.args, args["args"])
        self.assertEqual(json.loads(result), {"message_id": "M", "delivery_id": "D"})
        submit.reset_mock()
        for extra in ("reference", "idempotency_key", "session_context"):
            result = tool.handle({**args, "args": {**args["args"], extra: "injected"}},
                                 session_id="native", tool_call_id="actual")
            self.assertEqual(json.loads(result), {"error": "invalid_input"})
        submit.assert_not_called()

    def test_ink_selected_send_carries_the_discovery_binding_and_uses_one_call_id(self):
        binding = ("logical", 1)
        handle = object()
        submit = Mock(side_effect=[MayhemResult({"items": [{"session_id": "peer"}]}, reference=binding),
                                   MayhemResult({"message_id": "M", "delivery_id": "D"})])
        ctx = Mock()
        ink = InkSurface(submit, configured=lambda: True, route_handle=lambda _native, _key: handle,
                         session_cwd=Mock(return_value=None), post_card=Mock(), inject_message=Mock())
        ink.register(ctx)
        opened = {call.args[0]: call.args[1] for call in ctx.register_hook.call_args_list}["on_session_open"]
        context = SimpleNamespace(bound_session_key=lambda: "ink-route")
        with patch.dict("sys.modules", {"gateway.session_context": context}):
            opened(session_id="native", platform="tui")
        ctx.session_surface.return_value = "tui"
        command = ctx.register_command.call_args.args[1]
        def run(raw):
            return command(raw, session_id="native", session_key="ink-route", platform="tui")
        self.assertIn('"peer"', run("send"))
        self.assertIn('"peer"', run("select 1"))
        self.assertIn('message "M", delivery "D"', run("text hello"))
        self.assertIn("no active selection", run("text again"))
        discovery, send = [call.args[0] for call in submit.call_args_list]
        self.assertEqual((discovery.action, send.action), ("list", "send"))
        self.assertEqual((send.native_session, send.reference.route), ("native", "ink-route"))
        self.assertIs(send.reference.binding, binding)
        self.assertIs(send.reference.handle, handle)
        self.assertEqual(send.args, {"recipient_session_id": "peer", "text": "hello"})
        self.assertEqual(UUID(send.call_id).version, 4)

    def test_discord_profile_distinguishes_plain_inbox_and_enrolled_ink(self):
        submit = Mock(return_value=MayhemResult({"items": [], "next_cursor": "next"}))
        enrolled = Mock(return_value="enrolled result")
        ctx = Mock()
        register_chat(ctx, SimpleNamespace(turns=Mock(), active=None), submit=submit, tool=TOOL,
                      parse=conversation_arguments, render=render_result, is_enrolled={"ink"}.__contains__,
                      enrolled=enrolled)
        handle = ctx.register_tool.call_args.args[3]
        args = {"action": "inbox", "args": {}}
        with patch("mayhem_interconnect_adapter_hermes.surface.discord.chat._local_session", return_value=True):
            self.assertEqual(json.loads(handle(args, session_id="local")), {"items": [], "next_cursor": "next"})
            self.assertEqual(handle(args, session_id="ink", tool_call_id="call"), "enrolled result")
        self.assertEqual(submit.call_args.args[0].native_session, "local")
        self.assertEqual(submit.call_count, 1)
        enrolled.assert_called_once_with(args, session_id="ink", tool_call_id="call")
