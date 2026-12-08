"""Receiver cancellation against a disposable Mayhem Core."""
import importlib
import os
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path

from mayhem_interconnect_adapter_hermes.binding import Binding
from mayhem_interconnect_adapter_hermes.main import create_gateway, create_receiver
from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport


from core_layout import core_fixtures


class CorePollingTests(unittest.TestCase):
    @unittest.skipUnless(os.getenv('MAYHEM_BIN_DIR'), 'requires isolated Core binaries')
    def test_core_manual_and_close_release_waiter(self):
        fixture = core_fixtures()
        sys.path.insert(0, str(fixture))
        self.addCleanup(sys.path.remove, str(fixture))
        Core = importlib.import_module("polling_acceptance").Core
        with ExitStack() as stack:
            core = Core(stack, Path(os.environ['MAYHEM_BIN_DIR']))
            ctx = core.register(0, host_kind='hermes')
            token = core.root / 'adapter-token'
            token.touch(mode=0o600)
            token.write_text(core.tokens[0])
            client = MCPAdapter(MCPClient(StreamableHTTPTransport(f'http://127.0.0.1:{core.port}/mcp', token)))
            binding = Binding(ctx['session_id'], ctx['incarnation'], core.scope)
            gateway = create_gateway(core.root, core.scope, 'polling fixture', client)
            stack.callback(gateway.unload)
            delivery = Delivery(gateway.service, gateway.host_state, gateway.registry, start_turn=False)
            receiver = create_receiver(delivery, wait_ms=30000)
            stack.callback(receiver.close)
            route = gateway.registry.open('ink', 'key', 'native',
                                          binding=(binding.session_id, binding.incarnation),
                                          deliver=lambda text, delivery_id, key: {'ok': True})
            receiver.start('native', 'key', binding, route=route)
            core.waiters(1)
            page = receiver.manual('native', binding, lambda: client.read_inbox(ctx),
                                   delivery.claim_manual)
            self.assertEqual(page['items'], [])
            core.waiters(0)
            core.waiters(1)
            receiver.close()
            core.waiters(0)
            assert receiver.worker is not None
            self.assertFalse(receiver.worker.is_alive())
