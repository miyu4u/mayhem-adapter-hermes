"""Installed Ink slash handlers on one isolated Core and an observed MCP connection."""
import importlib
import json
import os
import re
import sqlite3
import sys
import unittest
from contextlib import ExitStack, closing
from unittest.mock import patch

from mayhem_interconnect_adapter_hermes.main import create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport


@unittest.skipUnless(sys.platform == 'darwin' and os.getenv('MAYHEM_TEST_FIRST_NATIVE') == '1', 'requires installed Hermes')
class InkCommandProgress(unittest.TestCase):
    def test_discovery_direct_send_and_reconnect(self):
        native = importlib.import_module('test_first_native')
        module = importlib.import_module('six_lab')
        lab = native.Lab(102)
        grants = module.grants
        def filters(case, alias, scope):
            rows = grants(case, alias, scope)
            if alias == 'H1':
                rows[0]['invoke'].extend({'tool': 'mayhem', 'action': k} for k in ('list-cwd', 'list-machine'))
            return rows
        with lab.resources, ExitStack() as stack:
            with patch.object(module, 'grants', filters):
                lab._broker()
            class Wire(native.DropFirstAck):
                def _observe(self, host, request, response):
                    args = request.get('params', {}).get('arguments', {})
                    action = args.get('action')
                    if action:
                        actions.append(action)
                    result = response.get('result', {})
                    if action == 'send' and args['args'].get('text') == 'response-loss' and 'message_id' in result.get('structuredContent', {}):
                        self.local.drop = True
            actions = []
            viewer, fixture, provider = native.host(lab, 'H1', stack, auto=False, wake=False, observer=Wire(lab))
            cmd = viewer.mayhem_command
            sid, own = native.wait_for(lambda: lab.db.execute("SELECT session_key,cwd FROM sessions WHERE introduction='H1'").fetchone(), 'Ink registration')
            self.assertTrue(own)
            spaced = str(lab.root / 'other cwd')
            def register(label, cwd, machine):
                client = MCPAdapter(MCPClient(StreamableHTTPTransport(lab.url + '/mcp', lab.token_files['H2'])))
                a = create_gateway(lab.homes['H2'] / label, lab._scope('H2'), label, client, machine_name=machine, session_cwd=lambda _: cwd)
                return a.service.bind(label).session_id
            a = register('one', own, 'desk')
            b = register('two', spaced, 'desk')
            c = register('three', spaced, 'laptop')
            for command, targets in [('list-cwd', {a}), ('list-cwd ' + spaced, {b, c}), ('list-machine desk', {a, b})]:
                self.assertEqual(set(re.findall(r'ses_[0-9a-f-]+', cmd(command))), targets)
            # The tool form accepts both filters in one request; slash supports one filter at a time.
            adapter = create_gateway(lab.homes['H2'] / 'tool', lab._scope('H2'), 'tool', MCPAdapter(MCPClient(StreamableHTTPTransport(lab.url + '/mcp', lab.token_files['H2']))))
            result = json.loads(HermesToolsSurface(lambda request: adapter.submit('tools', request)).handle({'action':'list', 'args':{'cwd':spaced, 'machine_name':'desk'}}, session_id='tool'))
            self.assertEqual({item['session_id'] for item in result['items']}, {b})
            before = actions.count('send')
            self.assertIn('Usage:', cmd('send ' + a))
            self.assertEqual(actions.count('send'), before)
            self.assertIn('accepted', cmd('send ' + a + ' normal'))
            self.assertEqual(actions.count('send'), before + 1)
            cmd('send ' + a + ' response-loss')
            self.assertEqual(lab.db.execute('SELECT count(*) FROM messages').fetchone()[0], 2)
            journal, = (fixture.hermes_home / 'mayhem/outbound').glob('*.sqlite')
            def pending():
                with closing(sqlite3.connect(journal.as_uri() + '?mode=ro', uri=True)) as db:
                    return db.execute('SELECT key,target,body FROM intent WHERE pending=1').fetchall()
            old = pending()
            self.assertEqual([row[1:] for row in old], [(a, 'response-loss')])
            start = len(actions)
            self.assertIn('same session', cmd('reconnect'))
            self.assertFalse({'send', 'ask'}.intersection(actions[start:]))
            self.assertEqual(pending(), old)
            self.assertEqual(tuple(lab.db.execute("SELECT session_key,incarnation FROM sessions WHERE introduction='H1'").fetchone()), (sid, 2))
            self.assertEqual(provider.requests('hermes'), [])
