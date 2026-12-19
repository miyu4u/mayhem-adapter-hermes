"""User-visible Ink choices, connections and command-local notifications."""

import unittest
from unittest.mock import Mock

from mayhem_interconnect_adapter_hermes.surface.ink import InkSurface
from mayhem_interconnect_adapter_hermes.surface.interface import MayhemResult


class InkUiTests(unittest.TestCase):
    def setUp(self):
        self.submit = Mock()
        self.ctx = Mock(spec=["session_surface", "register_command", "register_hook", "on_unload"])
        self.ctx.session_surface.return_value = "tui"
        route = object()
        self.ink = InkSurface(self.submit, configured=lambda: True, route_handle=lambda *_: route,
                              session_cwd=lambda _: None, post_card=None, inject_message=None)
        self.ink.register(self.ctx)
        self.ink.opened("a", "route-a")
        self.command = self.ctx.register_command.call_args.args[1]

    def call(self, raw, native="a", route="route-a"):
        return self.command(raw, session_id=native, session_key=route, platform="tui")

    def test_filtered_page_picker_preserves_exact_id_despite_matching_introductions(self):
        self.submit.side_effect = [MayhemResult({"items": [
            {"session_id": "first", "introduction": "same", "machine_name": "z"},
            {"session_id": "second", "introduction": "same", "machine_name": "a"},
        ]}, reference=("source", 1)), MayhemResult({"message_id": "m", "delivery_id": "d"})]
        self.ctx.ask_choice = Mock(return_value="second")
        self.assertIn("first", self.call("list-machine"))
        self.ctx.ask_choice.assert_not_called()
        self.assertIn('Selected "second"', self.call("select"))
        options = self.ctx.ask_choice.call_args.args[1]
        self.assertEqual([item["value"] for item in options], ["second", "first"])
        self.assertIn("second", options[0]["label"])
        self.assertIn("first", options[1]["label"])
        self.assertIn("accepted", self.call("text exact body"))
        request = self.submit.call_args.args[0]
        self.assertEqual(request.args, {"recipient_session_id": "second", "text": "exact body"})
        self.assertEqual(request.reference.binding, ("source", 1))

    def test_empty_page_never_prompts_or_reuses_a_previous_recipient(self):
        self.submit.side_effect = [MayhemResult({"items": [{"session_id": "peer"}], "next_cursor": "more"}),
                                   MayhemResult({"items": []})]
        self.ctx.ask_choice = Mock(return_value="peer")
        self.assertIn('Selected "peer"', self.call("send"))
        self.assertIn("No matching peers", self.call("next"))
        self.assertIn("no active selection", self.call("text stale"))
        self.assertEqual(self.ctx.ask_choice.call_count, 1)

    def test_connections_only_display_turn_label_and_separate_counts(self):
        self.ctx.turn_client = lambda: {"name": "Ink\n@all", "version": "private"}
        self.ctx.session_viewers = lambda: [{"name": "viewer"}]
        self.ctx.active_clients = lambda: [{"name": "viewer"}, {"name": "other profile"}]
        result = self.call("connections")
        self.assertIn('turn client: "Ink\\n＠all"', result)
        self.assertIn("session viewers: 1", result)
        self.assertIn("Gateway connections (all profiles): 2", result)
        self.assertNotIn("private", result)
        self.assertNotIn("other profile", result)
        self.assertIn("no matching Ink", self.call("connections", "foreign", "route-a"))
        self.submit.assert_not_called()

    def test_connections_distinguish_absent_api_from_empty_session(self):
        self.ctx.turn_client = lambda: None
        self.ctx.session_viewers = lambda: []
        result = self.call("connections")
        self.assertIn("turn client: not reported", result)
        self.assertIn("session viewers: 0", result)
        self.assertIn("Gateway connections (all profiles): unavailable", result)

    def test_overlapping_progress_edits_only_the_callers_notification(self):
        self.ink.opened("b", "route-b")
        first, second = Mock(ok=True), Mock(ok=True)
        self.ctx.post_message = Mock(side_effect=[first, second])
        def submit(request):
            if request.native_session == "b":
                return MayhemResult("Mayhem connected to a new session.")
            self.assertIn("new session", self.call("reconnect", "b", "route-b"))
            return MayhemResult([("outgoing", "private-id", "pending"), ("incoming", "done", "terminal")])
        self.submit.side_effect = submit
        self.assertIn('outgoing "private-id": pending', self.call("history"))
        first.edit.assert_called_once_with("Mayhem questions pending: 1.")
        second.edit.assert_called_once_with("Mayhem connected to a new session.")

    def test_reused_route_suppresses_late_progress_update(self):
        notification = Mock(ok=True)
        self.ctx.post_message = Mock(return_value=notification)
        def submit(_):
            self.ink.opened("b", "route-a")
            return MayhemResult([])
        self.submit.side_effect = submit
        self.call("history")
        notification.edit.assert_not_called()

    def test_refused_or_failed_notifications_do_not_mask_broker_result(self):
        refused, failed = Mock(ok=False), Mock(ok=True)
        failed.edit.side_effect = OSError("private gateway error")
        self.ctx.post_message = Mock(side_effect=[refused, failed, TimeoutError()])
        self.submit.return_value = MayhemResult.failed("forbidden")
        for _ in range(3):
            self.assertEqual(self.call("reconnect"), "Mayhem reconnect failed: permission denied.")
        refused.edit.assert_not_called()
        self.assertEqual(self.submit.call_count, 3)

    def test_keyless_command_has_no_notification_target(self):
        self.ink.opened("a", None)
        self.ctx.post_message = Mock()
        self.submit.return_value = MayhemResult([("incoming", "question", "pending")])
        self.assertIn('incoming "question": pending', self.call("history", route=None))
        self.ctx.post_message.assert_not_called()
