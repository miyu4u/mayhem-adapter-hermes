from contextlib import closing
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest import TestCase
from unittest.mock import Mock, patch

from gateway.session_context import bound_session_key, get_session_env, scoped_session_key
from hermes_state import SessionDB

from mayhem_interconnect_adapter_hermes.gateway.host_state import HostStateStore
from mayhem_interconnect_adapter_hermes.main import _configure_receive, configure_ink_receiver, create_gateway
from mayhem_interconnect_adapter_hermes.surface.hermes_tools import HermesToolsSurface
from mayhem_interconnect_adapter_hermes.surface.interface import MayhemRequest, MayhemResult


class PublicMigrationTests(TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(TemporaryDirectory()))
        self.scope = {"workspace": "test", "profile": "p"}
        self.store = HostStateStore(self.home, self.scope)

    def test_environment_is_not_a_bound_window(self):
        with patch.dict('os.environ', HERMES_SESSION_KEY='stale'):
            self.assertEqual(get_session_env('HERMES_SESSION_KEY'), 'stale')
            self.assertFalse(bound_session_key())
            with scoped_session_key('current'):
                self.assertEqual(bound_session_key(), 'current')
                self.assertEqual(get_session_env('HERMES_SESSION_KEY'), 'current')

    def test_receive_configuration_separates_permissions_and_plugin_settings(self):
        from hermes_cli.plugin_isolation import HOST_PROCESS_ENV

        for mode, wake, grant, cards, expected in (
            ('host', True, True, True, None),
            ('in_process', True, True, False, True),
            ('in_process', True, False, True, False),
            ('in_process', False, True, True, False),
            ('in_process', False, True, False, None),
            ('in_process', True, False, False, None),
        ):
            ctx, ink = Mock(), Mock()
            ctx.get_config.side_effect = lambda name, default: {'start_turn': wake}.get(name, default)
            ctx.has_capability.return_value = cards
            cfg = {'plugins': {'isolation': mode, 'entries': {'mayhem': {'allow_gateway_injection': grant}}}}
            gateway = create_gateway(self.home, self.scope, '', None)
            self.addCleanup(gateway.unload)
            with self.subTest(mode=mode, wake=wake, grant=grant, cards=cards), \
                    patch.dict('os.environ', {HOST_PROCESS_ENV: '1' if mode == 'host' else '0'}), \
                    patch('hermes_cli.config.load_config_readonly', return_value=cfg):
                _configure_receive(ctx, gateway, ink)
                if expected is None:
                    self.assertIsNone(gateway.receiver)
                    self.assertIn('inbox', gateway.receive_notice)
                else:
                    self.assertIs(gateway.ink_delivery.start_turn, expected)
                    gateway.ink_deliver('message', 'delivery', 'route')
                    self.assertEqual(ink.inject_message.call_count, int(expected))
                    self.assertEqual(ink.post_card.call_count, int(not expected))

    def test_card_fallback_notice_requires_a_live_route(self):
        from hermes_cli.plugin_isolation import HOST_PROCESS_ENV

        peer = Mock()
        peer.register_session.return_value = dict(session_id='logical', incarnation=1, resume_secret='proof')
        peer.read_inbox.return_value = {'items': []}
        gateway = create_gateway(self.home, self.scope, '', peer)
        self.addCleanup(gateway.unload)
        ctx = Mock()
        ctx.get_config.side_effect = lambda name, default: default
        ctx.has_capability.return_value = True
        cfg = {'plugins': {'isolation': 'in_process', 'entries': {'mayhem': {'allow_gateway_injection': False}}}}
        with patch.dict('os.environ', {HOST_PROCESS_ENV: '0'}), \
                patch('hermes_cli.config.load_config_readonly', return_value=cfg):
            _configure_receive(ctx, gateway, Mock())

        for key, expected in ((None, 'inbox'), ('live', 'cards')):
            with self.subTest(key=key):
                gateway.open_ink('n', key, resume=True)
                result = gateway.submit('tools', MayhemRequest('inbox', {}, 'n', f'call-{key}'))
                self.assertIsNone(result.failure)
                self.assertIn(expected, result.payload['receive_notice'])

    def test_keyless_and_new_sessions_keep_address_but_cannot_inject(self):
        peer = Mock()
        peer.register_session.return_value = dict(session_id='logical', incarnation=1, resume_secret='proof')
        peer.read_inbox.return_value = {'items': [{'delivery_id': 'd', 'payload': 'hello'}]}
        gateway = create_gateway(self.home, self.scope, '', peer)
        self.addCleanup(gateway.unload)
        called = Event()
        inject = Mock(side_effect=lambda *a, **kw: called.set())
        reader = configure_ink_receiver(gateway, None, inject, True)
        for key, resume in ((None, True), ('key', False), ('key', False)):
            gateway.open_ink('n', key, resume=resume)
            lane = reader.current_lane('n')
            self.assertIsNone(lane.route.deliver)
            gateway.ink_delivery.tick(reader, lane)
            gateway.before_model('n')
            gateway.end_turn('n')
            peer.read_inbox.assert_not_called()
        gateway.open_ink('n', 'new', resume=True)
        self.assertTrue(called.wait(3))
        gateway.open_ink('n', None, resume=True)
        self.assertIsNone(reader.current_lane('n').route.deliver)
        peer.register_session.assert_called_once()
        inject.assert_called_once()
        self.assertEqual(inject.call_args.kwargs['session_key'], 'new')
        peer.ack_delivery.assert_not_called()

    def test_current_cwd_only_for_correlated_implicit_local_filter(self):
        ctx = Mock()
        submit = Mock(return_value=MayhemResult({'items': []}))
        tools = HermesToolsSurface(submit, ctx=ctx, remember_cwd=self.store.remember_cwd)
        def run(native, args):
            tools.around_tool('mayhem', native, 'call', lambda: tools.handle(
                {'action': 'list-cwd', 'args': args}, session_id=native))
            return submit.call_args.args[0].args
        ctx.session_surface.return_value = 'tui'
        for native in ('a', 'b'):
            ctx.session_cwd.return_value = '/' + native
            self.assertEqual(run(native, {}), {'cwd': '/' + native})
        ctx.session_cwd.reset_mock()
        self.assertEqual(run('b', {'cwd': '/explicit'}), {'cwd': '/explicit'})
        ctx.session_surface.return_value = 'discord'
        self.assertEqual(run('a', {}), {})
        ctx.session_cwd.assert_not_called()
        reopened = HostStateStore(self.home, self.scope)
        self.assertEqual(reopened.cwd('a'), '/a')
        self.assertEqual(reopened.cwd('b'), '/b')
        self.assertIsNone(HostStateStore(self.home, {'profile': 'other'}).cwd('a'))

    def test_resume_registration_refreshes_persisted_cwd_after_restart(self):
        path = self.home / 'state.db'
        with closing(SessionDB(db_path=path)) as db:
            db.create_session('n', 'tui', cwd='/old')
        peer = Mock()
        peer.register_session.side_effect = [dict(session_id='logical', incarnation=i, resume_secret=f'proof{i}')
                                             for i in (1, 2)]
        first = create_gateway(self.home, self.scope, '', peer)
        first.service.bind('n')
        self.assertEqual(peer.register_session.call_args.args[1]['cwd'], '/old')
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE sessions SET cwd='/new' WHERE id='n'")
        reopened = create_gateway(self.home, self.scope, '', peer)
        reopened.service.bind('n')
        args = peer.register_session.call_args.args[1]
        self.assertEqual(args['resume_session_id'], 'logical')
        self.assertEqual(args['cwd'], '/new')

    def test_manual_and_legacy_questions_survive_restart_without_transcript(self):
        item = {'delivery_id': 'd', 'payload': {'kind': 'rpc.request', 'operation': 'conversation.ask',
                                                'request_id': 'manual', 'payload': 'question'}}
        self.store.record_questions('n', 'logical', [item, {**item, 'recipient_session_id': 'other'}])
        with patch.object(self.store, '_legacy_requests', return_value={'legacy': set()}):
            self.assertEqual(set(self.store.incoming_requests('n', 'logical')), {'legacy', 'manual'})
        reopened = HostStateStore(self.home, self.scope)
        with patch.object(reopened, '_transcript', side_effect=AssertionError('unexpected transcript read')):
            self.assertEqual(set(reopened.incoming_requests('n', 'logical')), {'legacy', 'manual'})
            self.assertIsNone(reopened.incoming_requests('n', 'other'))

    def test_legacy_inbox_is_scoped_to_recipient_even_when_other_binding_reads_first(self):
        def question(rid, **fields):
            return dict(fields, payload={'kind': 'rpc.request', 'operation': 'conversation.ask',
                                         'request_id': rid, 'payload': 'question'})

        items = [question('qA', recipient_session_id='A'), question('qB', recipient_session_id='B'),
                 question('conflict', recipient_session_id='A'), question('conflict', recipient_session_id='B'),
                 question('legacy'), question('invalid', recipient_session_id=None)]
        path = self.home / 'state.db'
        with closing(SessionDB(db_path=path)) as db:
            for native in ('fresh', 'upgrade'):
                db.create_session(native, 'tui')
                calls = [{'id': 'c', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]
                db.append_message(native, 'assistant', '', tool_calls=calls)
                db.append_message(native, 'tool', json.dumps({'items': items}), tool_name='mayhem', tool_call_id='c')
        with self.store.journal() as db, db:
            db.execute('CREATE TABLE history_import (native TEXT PRIMARY KEY, logical TEXT NOT NULL)')
            db.execute("INSERT INTO history_import VALUES('upgrade','B')")
            db.execute("INSERT INTO question VALUES('upgrade','B','qA')")
            db.execute("INSERT INTO question VALUES('upgrade','B','conflict')")
            db.execute("INSERT INTO question VALUES('upgrade','B','manual')")
        for native in ('fresh', 'upgrade'):
            expected = ['legacy', 'qB'] + (['manual', 'conflict'] if native == 'upgrade' else [])
            self.assertCountEqual(self.store.incoming_requests(native, 'B'), expected)
        path.rename(self.home / 'offline.db')
        reopened = HostStateStore(self.home, self.scope)
        for native in ('fresh', 'upgrade'):
            self.assertEqual(reopened.incoming_requests(native, 'A'), ['qA'])
        self.assertCountEqual(reopened.incoming_requests('upgrade', 'B'), ['legacy', 'qB', 'manual', 'conflict'])

    def test_single_recipient_repairs_all_old_owners_after_transcript_returns(self):
        with self.store.journal() as db, db:
            db.execute('CREATE TABLE history_import (native TEXT PRIMARY KEY, logical TEXT NOT NULL)')
            db.execute("INSERT INTO history_import VALUES('n','A')")
            db.execute('CREATE TABLE history_import_session (native TEXT, logical TEXT, PRIMARY KEY(native,logical))')
            db.executemany("INSERT INTO history_import_session VALUES('n',?)", [('A',), ('B',), ('C',)])
            db.executemany('INSERT INTO question VALUES(?,?,?)',
                           [('n', 'A', 'q'), ('n', 'B', 'q'), ('n', 'B', 'manual'), ('other', 'A', 'q')])
        self.assertCountEqual(self.store.incoming_requests('n', 'B'), ['q', 'manual'])

        path = self.home / 'state.db'
        with closing(SessionDB(db_path=path)) as db:
            db.create_session('n', 'tui')
            calls = [{'id': 'c', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]
            item = {'recipient_session_id': 'C', 'delivery_id': 'd', 'payload': {
                'kind': 'rpc.request', 'operation': 'conversation.ask', 'request_id': 'q', 'payload': 'question'}}
            db.append_message('n', 'assistant', '', tool_calls=calls)
            db.append_message('n', 'tool', json.dumps({'items': [item]}), tool_name='mayhem', tool_call_id='c')
        self.assertEqual(self.store.incoming_requests('n', 'B'), ['manual'])
        path.rename(self.home / 'offline.db')
        reopened = HostStateStore(self.home, self.scope)
        self.assertEqual(reopened.incoming_requests('n', 'A'), [])
        self.assertEqual(reopened.incoming_requests('n', 'C'), ['q'])
        self.assertEqual(reopened.request_ids('other', 'A'), ['q'])

    def test_unaddressed_inbox_preserves_existing_question_owners(self):
        item = {'delivery_id': 'd', 'payload': {'kind': 'rpc.request', 'operation': 'conversation.ask',
                                                'request_id': 'q', 'payload': 'question'}}
        cases = [('single', ('A',)), ('ambiguous', ('A', 'C')), ('unowned', ())]
        path = self.home / 'state.db'
        with closing(SessionDB(db_path=path)) as db:
            for native, owners in cases:
                db.create_session(native, 'tui')
                calls = [{'id': 'c', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]
                db.append_message(native, 'assistant', '', tool_calls=calls)
                db.append_message(native, 'tool', json.dumps({'items': [item]}), tool_name='mayhem', tool_call_id='c')
                for owner in owners:
                    self.store.record_questions(native, owner, [item])

        def check(store):
            for native, owners in cases:
                with self.subTest(native=native):
                    expected = owners or ('B',)
                    for logical in ('B', 'A', 'C'):
                        self.assertEqual(store.incoming_requests(native, logical), ['q'] if logical in expected else [])

        check(self.store)
        path.rename(self.home / 'offline.db')
        check(HostStateStore(self.home, self.scope))

    def test_offline_local_question_does_not_complete_another_bindings_import(self):
        with self.store.journal() as db, db:
            db.execute('CREATE TABLE history_import (native TEXT PRIMARY KEY, logical TEXT NOT NULL)')
            db.execute("INSERT INTO history_import VALUES('n','A')")
            db.execute("INSERT INTO question VALUES('n','B','local')")
        reopened = HostStateStore(self.home, self.scope)
        self.assertEqual(reopened.incoming_requests('n', 'B'), ['local'])
        with patch.object(reopened, '_legacy_requests', return_value={'qB': {'B'}, 'old': set()}):
            self.assertCountEqual(reopened.incoming_requests('n', 'B'), ['local', 'qB'])
        self.assertEqual(reopened.incoming_requests('n', 'A'), ['old'])

    def test_latest_physical_row_is_scoped_and_independent_of_timestamp(self):
        self.assertEqual(self.store._floor('n'), 0)
        with closing(SessionDB(db_path=self.home / 'state.db')) as db:
            db.create_session('n', 'cli')
            db.create_session('other', 'cli')
            self.assertEqual(self.store._floor('n'), 0)
            db.append_message('n', 'user', 'late', timestamp=500)
            expected = db.append_message('n', 'tool', 'x' * 1000000, timestamp=100,
                                         tool_name='mayhem', tool_call_id='call')
            db.append_message('other', 'user', 'other')
        self.assertEqual(self.store._floor('n'), expected)
        self.assertEqual(self.store._floor('missing'), 0)
