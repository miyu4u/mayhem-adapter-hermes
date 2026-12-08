from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock, patch

from mayhem_interconnect_adapter_hermes.binding import Binding
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
from mayhem_interconnect_adapter_hermes.main import configure_ink_receiver, create_gateway
from mayhem_interconnect_adapter_hermes.receiver import _Lane
from mayhem_interconnect_adapter_hermes.surface.interface import InkReference, MayhemRequest


SCOPE = {"workspace": "workspace", "profile": "profile"}


class Peer:
    def __init__(self):
        self.registrations = 0
        self.sends = []

    def register_session(self, _scope, args):
        self.registrations += 1
        return {
            "session_id": args.get("resume_session_id", f"logical-{self.registrations}"),
            "incarnation": self.registrations,
            "resume_secret": f"secret-{self.registrations}",
        }

    def close_session(self, _context):
        return {}

    def heartbeat(self, _context):
        return {}

    def send(self, context, recipient, text, _key):
        self.sends.append((context["session_id"], recipient, text))
        return {"message_id": "message", "delivery_id": "delivery"}


class GatewayTests(unittest.TestCase):
    def gateway(self, peer):
        directory = self.enterContext(TemporaryDirectory())
        gateway = create_gateway(Path(directory), SCOPE, "", peer)
        self.addCleanup(gateway.unload)
        return gateway

    def test_retired_ink_handle_cannot_send_after_same_route_reopens(self):
        peer = Peer()
        gateway = self.gateway(peer)
        gateway.open_ink("native", "route")
        previous = gateway.ink_reference("native", "route")
        gateway.finalize("native")
        gateway.open_ink("native", "route")
        current = gateway.ink_reference("native", "route")
        args = {"recipient_session_id": "recipient", "text": "hello"}

        rejected = gateway.submit("ink", MayhemRequest("send", args, "native", "previous",
                                                       InkReference("route", handle=previous)))
        self.assertEqual(rejected.failure.code, "ink_route_required")
        self.assertEqual(peer.sends, [])
        result = gateway.submit("ink", MayhemRequest("send", args, "native", "current",
                                                     InkReference("route", handle=current)))
        self.assertEqual(result.payload, {"message_id": "message", "delivery_id": "delivery"})
        self.assertEqual(peer.sends, [("logical-2", "recipient", "hello")])

    def test_old_poll_result_cannot_display_on_a_reused_ink_route(self):
        entered, release, displayed = Event(), Event(), Event()

        class PollingPeer(Peer):
            def read_inbox(self, context, _cursor=None):
                logical = context["session_id"]
                if logical == "logical-1":
                    entered.set()
                    if not release.wait(4):
                        raise TimeoutError("old poll was not released")
                return {"items": [{"delivery_id": logical, "payload": logical}]}

        gateway = self.gateway(PollingPeer())
        self.addCleanup(release.set)
        cards = []

        def display(card, *, session_key):
            cards.append((session_key, card["id"]))
            displayed.set()

        configure_ink_receiver(gateway, display, None, False)
        gateway.open_ink("old", "route")
        self.assertTrue(entered.wait(4), "old poll did not start")
        gateway.open_ink("new", "route")
        release.set()
        self.assertTrue(displayed.wait(4), "replacement route did not receive a card")
        self.assertEqual(cards, [("route", "logical-2")])
        self.assertIsNone(gateway.ink_reference("old", "route"))

    def test_owner_replacement_after_claim_keeps_undispatched_card_manually_readable(self):
        gateway = self.gateway(Peer())
        store, registry = gateway.host_state, gateway.registry
        deliver = Mock()
        handle = registry.open("ink", "route", "native", binding=("logical", 1), deliver=deliver)
        old = _Lane("native", "route", Binding("logical", 1, SCOPE), route=handle)
        store.attach(old)
        delivery = Delivery(gateway.service, store, registry)
        item = {"delivery_id": "pending-card", "payload": "manually readable"}
        verify_owner = store.verify_owner

        def replace_before_dispatch(lane):
            # The old claim is committed. Another incarnation now owns the file.
            next_binding = Binding("logical", 2, SCOPE)
            route = registry.open("ink", "route", "native", binding=("logical", 2), deliver=deliver)
            store.attach(_Lane("native", "route", next_binding, route=route))
            verify_owner(lane)

        with patch.object(store, "verify_owner", side_effect=replace_before_dispatch):
            with self.assertRaisesRegex(CallError, "stale_incarnation"):
                delivery.auto(old, [item])
        deliver.assert_not_called()
        route = registry.for_native("ink", "native")
        current = _Lane("native", "route", Binding("logical", 2, SCOPE), route=route)
        self.assertEqual(delivery.claim_manual(current, {"items": [item]}, "manual-call"), {"items": [item]})

    def test_retired_ink_recovery_cannot_dispatch_the_next_intent(self):
        recoveries = []

        class RecoveringPeer(Peer):
            def read_inbox(self, _context, _cursor=None):
                return {"items": []}

            def send(self, context, _recipient, text, key):
                if context["incarnation"] == 1:
                    initial_keys[text] = key
                    raise CallError("mcp_response_unavailable")
                recoveries.append((text, key))
                if len(recoveries) == 1:
                    gateway.registry.retire(gateway.ink_reference("native", "route"))
                return {"message_id": f"message-{text}", "delivery_id": f"delivery-{text}"}

        initial_keys = {}
        gateway = self.gateway(RecoveringPeer())
        original = gateway.service.bind("native")
        for text in ("first", "second"):
            with self.assertRaisesRegex(CallError, "mcp_response_unavailable"):
                gateway.service.submit_outbound(original.context(SCOPE), text, "send",
                                                {"recipient_session_id": "peer", "text": text})
        gateway.service.invalidate("native")
        configure_ink_receiver(gateway, Mock(), None, False)

        gateway.open_ink("native", "route")
        self.assertEqual(len(recoveries), 1)
        self.assertIn(recoveries[0], initial_keys.items())
        gateway.open_ink("native", "route")
        self.assertCountEqual(recoveries, initial_keys.items())
