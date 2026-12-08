"""Cross-session assertions using Hermes adapter entry points and a disposable Core."""
import importlib
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from threading import Event
from time import monotonic, sleep
from unittest.mock import patch

from core_layout import core_fixtures

from mayhem_interconnect_adapter_hermes.main import create_gateway, configure_ink_receiver
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport


def until(predicate):
    end = monotonic() + 5
    while monotonic() < end:
        if predicate():
            return
        sleep(0.02)
    raise AssertionError('Core observation deadline elapsed')


@unittest.skipUnless(os.getenv('MAYHEM_BIN_DIR'), 'requires isolated Core binaries')
class CoreLifecycleTests(unittest.TestCase):
    def lab(self, case):
        fixture = core_fixtures()
        with patch.object(sys, 'path', [str(fixture), *sys.path]):
            lab = importlib.import_module('six_lab').Lab(case)
        self.addCleanup(lab.resources.close)
        lab._broker()
        return lab

    def adapter(self, lab, role):
        client = MCPAdapter(MCPClient(StreamableHTTPTransport(lab.url + '/mcp', lab.token_files[role])))
        adapter = create_gateway(lab.homes[role], lab._scope(role), role, client)
        self.addCleanup(adapter.unload)
        return adapter

    def test_slow_host_heartbeat_and_other_lane_survives_finalize(self):
        lab = self.lab(102)
        sender = lab.direct('D')
        adapter = self.adapter(lab, 'H1')
        entered, release = Event(), Event()
        cards = []

        def post(card, *, session_key):
            cards.append((session_key, card['id']))
            if len(cards) == 1:
                entered.set()
                release.wait(8)
            return {'ok': True}

        self.addCleanup(release.set)
        with patch('mayhem_interconnect_adapter_hermes.receiver._INTERVAL', 0.02), patch('mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT', 0.15):
            configure_ink_receiver(adapter, post, None, False)
            adapter.open_ink('A', 'route-a')
            adapter.open_ink('B', 'route-b')
            a, b = adapter.service.current_binding('A'), adapter.service.current_binding('B')
            def presence(session):
                return tuple(lab.db.execute('SELECT status,incarnation,last_heartbeat_at FROM sessions WHERE session_key=?', (session,)).fetchone())
            def send(key):
                return sender.call('send', {'recipient_session_id': b.session_id, 'text': key}, key=key)['delivery_id']
            untouched = presence(sender.session_id)
            first = send('before-close')
            self.assertTrue(entered.wait(5))
            before_a, before_b = presence(a.session_id), presence(b.session_id)
            until(lambda: presence(a.session_id)[2] > before_a[2] and presence(b.session_id)[2] > before_b[2])
            self.assertEqual(presence(sender.session_id), untouched)
            release.set()
            adapter.finalize('A')
            closed = presence(a.session_id)
            self.assertNotEqual(closed[0], 'ONLINE')
            second = send('after-close')
            until(lambda: ('route-b', second) in cards)
            self.assertEqual(cards, [('route-b', first), ('route-b', second)])
            self.assertEqual(presence(b.session_id)[:2], before_b[:2])
            self.assertEqual(presence(a.session_id), closed)
            self.assertNotIn('A', adapter.receiver.lanes)

    def test_core_expiry_recovers_the_same_logical_session_and_receives_again(self):
        lab = self.lab(102)
        sender = lab.direct('D')
        adapter = self.adapter(lab, 'H1')
        offered = Event()
        cards = []

        def post(card, *, session_key):
            cards.append((session_key, card['id']))
            offered.set()
            return {'ok': True, 'card_id': card['id']}

        with patch('mayhem_interconnect_adapter_hermes.receiver._INTERVAL', 0.02), patch('mayhem_interconnect_adapter_hermes.receiver._HEARTBEAT', 0.25):
            configure_ink_receiver(adapter, post, None, False)
            adapter.open_ink('A', 'route-a')
            initial = adapter.service.current_binding('A')
            db_uri = (lab.root / 'core.sqlite').as_uri() + '?mode=rw'
            with closing(sqlite3.connect(db_uri, uri=True)) as db, db:
                db.execute('UPDATE sessions SET expires_at=1 WHERE session_key=?', (initial.session_id,))

            def resumed():
                binding = adapter.service.current_binding('A')
                return binding if binding and binding.incarnation > initial.incarnation else None

            until(resumed)
            current = resumed()
            self.assertEqual((current.session_id, current.incarnation), (initial.session_id, initial.incarnation + 1))
            delivery = sender.call('send', {'recipient_session_id': current.session_id, 'text': 'after Core expiry'}, key='after-expiry')['delivery_id']
            self.assertTrue(offered.wait(5))
            self.assertEqual(cards, [('route-a', delivery)])

    def test_registration_response_loss_across_process_replacement(self):
        lab = self.lab(102)
        role = 'H1'
        # Crash precisely between committed HTTP registration and local receipt persistence.
        program = '''
import json, os, sys
from pathlib import Path
from mayhem_interconnect_adapter_hermes.binding import BindingStore, BindingError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport
url, token, home, scope, phase = sys.argv[1:]
client = MCPAdapter(MCPClient(StreamableHTTPTransport(url, Path(token))))
store = BindingStore(Path(home)/'bindings', json.loads(scope))
def invoke(scope, request):
    result = client.register_session(scope, request)
    if phase == 'first':
        os._exit(71)
    return result
try:
    store.get_or_register('native', 'crash fixture', invoke)
except BindingError:
    sys.exit(72)
'''
        args = [sys.executable, '-B', '-c', program, lab.url + '/mcp', str(lab.token_files[role]), str(lab.homes[role]), json.dumps(lab._scope(role))]
        def rows():
            return list(map(tuple, lab.db.execute('SELECT session_key,incarnation FROM sessions ORDER BY id')))
        self.assertEqual(rows(), [])
        committed = []
        for phase, code in [('first', 71), ('replacement', 72)]:
            run = subprocess.run([*args, phase], cwd=Path(__file__).resolve().parents[2] / "src", capture_output=True, timeout=10)
            self.assertEqual(run.returncode, code, run.stderr)
            if phase == 'first':
                committed = rows()
                self.assertEqual(len(committed), 1)
            else:
                self.assertEqual(rows(), committed)
