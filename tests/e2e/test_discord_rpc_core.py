"""Discord tool middleware + real Core; native human-turn admission is supplied at the seam."""
import importlib
import json
import os
import sys
import unittest
from itertools import count
from types import SimpleNamespace
from unittest.mock import Mock, patch

from core_layout import core_fixtures

from mayhem_interconnect_adapter_hermes.main import create_gateway, register_discord_chat
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.surface.discord.turns import DiscordSession, DiscordTurns
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport


@unittest.skipUnless(os.getenv('MAYHEM_BIN_DIR'), 'requires isolated Core binaries')
class DiscordRPCTests(unittest.TestCase):
    def setUp(self):
        fixture = core_fixtures()
        with patch.object(sys, 'path', [str(fixture), *sys.path]):
            module = importlib.import_module('six_lab')
        lab = self.lab = module.Lab(103)
        self.addCleanup(lab.resources.close)
        grants = module.grants
        def include_send(case, alias, scope):
            rows = grants(case, alias, scope)
            if alias == 'H1':
                rows[0]['invoke'].append({'tool': 'mayhem', 'action': 'send', 'resource': {'kind': 'session', 'relation': 'scope_recipient'}})
            return rows
        with patch.object(module, 'grants', include_send):
            lab._broker()
        self.ids = {}
        self.invoke = {}
        self.clients = {}
        calls = count(1)
        for role in ('H1', 'H2', 'P1'):
            client = self.clients[role] = MCPAdapter(MCPClient(StreamableHTTPTransport(lab.url + '/mcp', lab.token_files[role])))
            adapter = create_gateway(lab.homes[role], lab._scope(role), role, client)
            self.addCleanup(adapter.unload)
            self.ids[role] = adapter.service.bind(role).session_id
            ctx = Mock()
            ctx.turn_origin.return_value = ctx.in_delegated_child.return_value = ctx.fork_origin.return_value = False
            turns = DiscordTurns({}, owns_guild=lambda _: False, rotated=lambda: None)
            pin = turns.session = DiscordSession(role, 'thread-' + role)
            self.enterContext(patch.object(
                turns, 'permits',
                side_effect=lambda native, turn, expected=role, expected_pin=pin, route_turns=turns:
                    native == expected and turn == 'user-turn' and route_turns.current() is expected_pin,
            ))
            register_discord_chat(ctx, SimpleNamespace(active=None, connection=object(), turns=turns), adapter,
                                  HermesToolsSurface(lambda request, gateway=adapter: gateway.submit('tools', request)))
            handle = ctx.register_tool.call_args.args[3]
            around = ctx.register_middleware.call_args.args[1]
            def invoke(action, args, *, handler=handle, hook=around, native=role):
                return json.loads(hook('mayhem', native, 'user-turn', str(next(calls)), lambda: handler({'action': action, 'args': args}, session_id=native)))
            self.invoke[role] = invoke
        self.enterContext(patch('mayhem_interconnect_adapter_hermes.surface.discord.chat._local_session', return_value=False))

    def test_manual_read_and_original_request_survive_lost_status_and_wrong_replies(self):
        send, receive, stranger = [self.invoke[k] for k in ('H1', 'H2', 'P1')]
        target = self.ids['H2']
        msg = send('send', {'recipient_session_id': target, 'text': 'plain'})
        ask = send('ask', {'recipient_session_id': target, 'text': 'question'})
        rid = ask['request_id']
        self.assertEqual(ask['status'], 'accepted')
        def counts():
            return tuple(self.lab.db.execute("SELECT count(*), count(DISTINCT CASE WHEN message_kind='RPC_REQUEST' THEN request_key END), (SELECT count(*) FROM deliveries) FROM messages").fetchone())
        initial = counts()
        self.assertEqual(initial, (2, 1, 2))
        self.assertEqual(stranger('inbox', {})['items'], [])
        items = receive('inbox', {})['items']
        self.assertCountEqual([x['delivery_id'] for x in items], [msg['delivery_id'], self.lab.delivery_for(rid)])
        self.assertEqual([x['payload']['request_id'] for x in items if isinstance(x.get('payload'), dict) and 'request_id' in x['payload']], [rid])
        self.assertEqual(counts(), initial)
        self.assertEqual(send('status', {'request_id': rid})['status'], 'accepted')
        self.assertIn('error', stranger('reply', {'request_id': rid, 'text': 'wrong'}))
        self.assertEqual(receive('reply', {'request_id': rid, 'text': 'answer'})['status'], 'succeeded')
        after_reply = counts()
        client = self.clients['H1']
        status_call = client.status
        def drop(context, request_id):
            status_call(context, request_id)
            raise CallError('mcp_response_unavailable')
        with patch.object(client, 'status', side_effect=drop):
            self.assertEqual(send('status', {'request_id': rid}), {'error': 'mcp_response_unavailable'})
        self.assertIn('error', stranger('reply', {'request_id': rid, 'text': 'overwrite'}))
        status = send('status', {'request_id': rid})
        self.assertEqual((status['request_id'], status['status'], status['result']), (rid, 'succeeded', 'answer'))
        self.assertEqual(counts(), after_reply)
        self.assertEqual(counts()[1], 1)
