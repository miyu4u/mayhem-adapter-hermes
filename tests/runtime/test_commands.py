import importlib.util
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch


root = Path(__file__).resolve().parents[2] / 'src/mayhem_interconnect_adapter_hermes'
spec = importlib.util.spec_from_file_location('command_plugin', root / '__init__.py', submodule_search_locations=[str(root)])
package = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = package
spec.loader.exec_module(package)
from command_plugin.binding import Binding, BindingStore
from command_plugin.connector.adapter.mcp_adapter import MCPAdapter
from command_plugin.main import create_gateway, create_ink_surface
from command_plugin.service.outbound_journal import OutboundJournal
from command_plugin.service.service import MayhemService
from command_plugin.surface.history import render_history
from connector_fixture import ToolPeer


class Host:
    def __init__(self):
        self.surface = 'local'
        self.hooks = {}
    def session_surface(self):
        return self.surface
    def register_command(self, name, handler, **kwargs):
        self.name, self.handler = name, handler
    def register_hook(self, name, handler):
        self.hooks[name] = handler
    def on_unload(self, callback):
        self.unload = callback


class Store:
    def __init__(self, adapter):
        self.adapter = adapter
    def get_or_register(self, session_id, introduction, register, caps=(), *, expected=None):
        if self.adapter.current is None:
            self.adapter.generation += 1
            self.adapter.current = Binding('logical', self.adapter.generation, self.adapter.scope)
        return self.adapter.current
    def invalidate(self, session_id):
        self.adapter.current = None
    def close(self, session_id, close):
        self.invalidate(session_id)


class Adapter:
    def __init__(self, home):
        self.home = home
        self.scope = {'workspace': 'w', 'profile': 'p'}
        self.introduction = 'intro'
        self.generation = 1
        self.current = Binding('logical', 1, self.scope)
        self.binding = Store(self)
        self.client = MCPAdapter(ToolPeer(lambda *args: self.call(*args)))
        self.calls = []
        self.send_result = {'message_id': 'm1', 'delivery_id': 'd1'}
        self.intro = 'same'
        self.gateway = create_gateway(home, self.scope, self.introduction, self.client)
        self.gateway.presence = None
        self.gateway.service.bind = self._bind
        self.gateway.service.invalidate = lambda native, **kwargs: self.binding.invalidate(native)
        self.gateway.service.close = lambda native: self.binding.close(native, self.client.close_session)
        self.gateway.service.conversation = lambda action, args, context: self.call('mayhem', action, args, context)
        self.gateway.service.status = lambda context, request_id: self.call('mayhem', 'status', {'request_id': request_id}, context)
        self.gateway.service.request_ids = lambda context: ['r1', 'r2', 'r3']
        self.gateway.service.submit_outbound = self.submit_outbound
    def submit_outbound(self, context, call_id, action, args):
        self.calls.append((action, dict(args), 'native', call_id))
        return self.send_result
    def _bind(self, session_id, caps=(), *, expected=None):
        return self.binding.get_or_register(session_id, self.introduction, self.client.register_session,
                                            caps, expected=expected)
    def use_journal(self, directory):
        service = self.gateway.service
        service._journal = OutboundJournal(directory)
        service.submit_outbound = MayhemService.submit_outbound.__get__(service)
        service.request_ids = MayhemService.request_ids.__get__(service)
        return service
    def call(self, tool, action, args, context):
        return json.loads(self.handle({'action': action, 'args': args}, session_id='native'))
    def handle(self, request, *, session_id, tool_call_id=None):
        action, args = request['action'], request['args']
        self.calls.append((action, args, session_id, tool_call_id))
        if action in {'list', 'list-cwd', 'list-machine'}:
            if 'cursor' in args:
                return json.dumps({'items': [{'session_id': 'p2'}]})
            return json.dumps({'items': [{'session_id': 'p1', 'introduction': self.intro,
                                          'machine_name': 'machine A', 'cwd': '/path with spaces'}], 'next_cursor': 'cursor'})
        if action == 'status':
            return json.dumps({'request_id': args['request_id'], 'status': {'r1': 'accepted', 'r2': 'succeeded', 'r3': 'uncertain', 'question': 'accepted', 'auto': 'succeeded'}[args['request_id']], 'result': 'secret peer body'})
        return json.dumps(self.send_result)


class CommandTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)
        self.host = Host()
        self.adapter = Adapter(self.home)
        self.ink = create_ink_surface(self.adapter.gateway, self.host)
        self.ink.register(self.host)
        self.command = self.host.handler
        self.open('native', 'route')
    def open(self, session, route, platform='tui'):
        if platform == 'tui':
            self.ink.opened(session, route)
            self.adapter.gateway.open_ink(session, route)
    def call(self, text, session='native', route='route', platform='local'):
        return self.command(text, session_id=session, session_key=route, platform=platform)
    def sends(self):
        return [c for c in self.adapter.calls if c[0] == 'send']
    def test_gate_and_menu(self):
        self.assertEqual(self.host.name, 'mayhem')
        self.assertIn('/mayhem send', self.call(''))
        self.assertIn('Ink TUI required', self.call('send', platform='discord'))
        self.host.surface = 'discord'
        self.assertIn('manual', self.call('send').lower())
        self.assertEqual(self.adapter.calls, [])
    def test_local_requires_exact_tui_open_route_and_cleanup(self):
        self.assertIn('/mayhem send', self.call(''))
        self.assertIn('no matching Ink', self.call('', session='foreign'))
        self.assertIn('no matching Ink', self.call('', route='foreign'))
        self.open('foreign', 'foreign-route', platform='local')
        self.assertIn('no matching Ink', self.call('', session='foreign', route='foreign-route'))
        self.open('native', 'new-route')
        self.assertIn('no matching Ink', self.call(''))
        self.assertIn('/mayhem send', self.call('', route='new-route'))
        self.host.hooks['on_session_finalize'](session_id='native')
        self.assertIn('no matching Ink', self.call('', route='new-route'))
        self.open('native', 'route')
        self.host.unload()
        self.assertIn('no matching Ink', self.call(''))
    def test_route_reassigned_to_another_native_session_discards_flow(self):
        self.call('send'); self.call('select 1')
        self.open('replacement', 'route')
        self.assertIn('no matching Ink', self.call('text body'))
        self.assertIn('/mayhem send', self.call('', session='replacement'))
        self.open('native', 'route')
        self.assertIn('no active selection', self.call('text body'))
        self.assertEqual(self.sends(), [])
    def test_unconfigured_broker_commands_have_manual_path(self):
        self.adapter.gateway.service._client = None
        for action in ('send', 'next', 'history', 'reconnect', 'text body'):
            result = self.call(action)
            self.assertIn('not configured', result)
            self.assertIn('manually', result)
        self.assertIn('nothing sent', self.call('cancel'))
    def test_paging_and_single_send(self):
        first = self.call('send')
        self.assertIn('"p1" — "same"', first)
        self.assertIn('machine A', first)
        self.assertIn('/path with spaces', first)
        self.assertIn('"p2" — (missing)', self.call('next'))
        self.assertEqual(self.adapter.calls[-1][1], {'cursor': 'cursor'})
        self.assertIn('p2', self.call('select 1'))
        result = self.call('text hello')
        for value in ('accepted', 'p2', 'm1', 'd1', 'not yet confirmed'):
            self.assertIn(value, result)
        self.assertIn('no active selection', self.call('text hello'))
        self.assertEqual(len(self.sends()), 1)
        self.assertEqual(self.sends()[0][1], {'recipient_session_id': 'p2', 'text': 'hello'})
        from uuid import UUID
        UUID(self.sends()[0][3])

    def test_native_picker_matches_one_page_and_waits_for_text(self):
        from hermes_cli.plugin_choices import bind_asker
        from hermes_cli.plugins_context import PluginContext

        self.host.ask_choice = PluginContext.ask_choice.__get__(self.host)
        self.adapter.intro = 'shared\n@everyone\x1b'
        pages = []
        def pick(_, labels):
            pages.append(labels)
            return labels[-1]
        with bind_asker(pick):
            self.assertIn('Selected "p1"', self.call('send'))
            self.assertIn('Selected "p2"', self.call('next'))
            self.assertEqual(self.sends(), [])
            self.assertIn('accepted', self.call('text second'))
            self.assertIn('no active selection', self.call('text duplicate'))
        self.assertEqual(len(pages), 2)
        self.assertIn('p1', pages[0][0])
        self.assertNotIn('p1', pages[1][0])
        for unsafe in ('\n', '\x1b', '@everyone'):
            self.assertNotIn(unsafe, pages[0][0])
        self.assertEqual([call[1] for call in self.sends()], [{'recipient_session_id': 'p2', 'text': 'second'}])

    def test_native_picker_clears_previous_recipient_on_cancel_and_unavailable_ui(self):
        from hermes_cli.plugin_choices import bind_asker
        from hermes_cli.plugins_context import PluginContext

        self.host.ask_choice = PluginContext.ask_choice.__get__(self.host)
        self.call('list')
        for answer in (None, 'p2'):
            with self.subTest(answer=answer), bind_asker(lambda *_: answer):
                self.call('select 1')
                self.assertIn('nothing sent', self.call('select'))
                self.assertIn('no active selection', self.call('text stale'))
        self.call('select 1')
        fallback = self.call('send')
        self.assertIn('nothing sent', fallback)
        self.assertIn('/mayhem select N', fallback)
        self.assertIn('no active selection', self.call('text stale'))
        self.assertEqual(self.sends(), [])
        self.call('select 1')
        self.assertIn('accepted', self.call('text manual'))

    def test_late_picker_reply_cannot_override_another_command_or_open(self):
        with ThreadPoolExecutor(max_workers=1) as worker:
            for action in ('cancel', 'next', 'reconnect', 'reopen', 'finalize'):
                with self.subTest(action=action):
                    self.open('native', 'route')
                    self.call('list')
                    def change():
                        if action == 'reopen':
                            self.open('replacement', 'route')
                            self.open('native', 'route')
                        elif action == 'finalize':
                            self.host.hooks['on_session_finalize'](session_id='native')
                        else:
                            self.call(action)
                    def pick(*_):
                        # A different worker must be able to finish while the picker is suspended.
                        worker.submit(change).result(timeout=2)
                        return 'p1'
                    self.host.ask_choice = pick
                    self.assertIn('expired', self.call('select'))
                    self.call('text stale')
        self.assertEqual(self.sends(), [])

    def test_binding_replacement_during_prompt_rejects_selection(self):
        def pick(*_):
            self.adapter.current = Binding('logical', 2, self.adapter.scope)
            self.adapter.gateway.open_ink('native', 'route')
            return 'p1'
        self.host.ask_choice = pick
        self.assertIn('binding changed', self.call('send'))
        self.assertIn('no active selection', self.call('text stale'))
        self.assertEqual(self.sends(), [])

    def test_keyless_opens_keep_separate_menus_and_discard_previous_route_selection(self):
        self.call('list')
        self.call('select 1')
        self.open('native', None)
        self.assertIn('no matching Ink', self.call('text stale'))
        self.assertIn('no active selection', self.call('text stale', route=None))
        self.open('other', None)
        self.assertIn('p1', self.call('list', route=None))
        self.call('select 1', route='')
        self.assertIn('no active selection', self.call('text wrong', session='other', route=None))
        self.assertIn('accepted', self.call('text ok', route=None))
        self.assertEqual([call[1]['text'] for call in self.sends()], ['ok'])

    def test_direct_send_preserves_exact_recipient_and_body_without_discovery(self):
        body = '  hello\nworld  '
        result = self.call('send 12 ' + body)
        self.assertIn('accepted by broker to "12"', result)
        self.assertEqual([call[0] for call in self.adapter.calls], ['send'])
        self.assertEqual(self.sends()[0][1], {'recipient_session_id': '12', 'text': body})
        self.assertIn('no active selection', self.call('text again'))
        self.assertEqual(len(self.sends()), 1)

    def test_partial_direct_send_clears_selection_and_does_not_discover(self):
        for partial in ('send ', 'send target', 'send target ', 'send target  \n ', 'send  body', 'send a\tb body'):
            with self.subTest(partial=partial):
                self.call('send'); self.call('select 1')
                self.adapter.calls.clear()
                self.assertIn('Usage:', self.call(partial))
                self.assertIn('no active selection', self.call('text stale'))
                self.assertEqual(self.adapter.calls, [])

    def test_direct_send_clears_only_current_route_draft(self):
        self.open('other', 'other-route')
        self.call('send'); self.call('select 1')
        self.call('send', session='other', route='other-route')
        self.call('select 1', session='other', route='other-route')
        self.assertIn('no matching Ink', self.call('send target bad', route='wrong'))
        self.assertIn('accepted', self.call('send target direct'))
        self.assertIn('no active selection', self.call('text stale'))
        self.assertIn('accepted', self.call('text other', session='other', route='other-route'))
        self.assertEqual([call[1] for call in self.sends()], [
            {'recipient_session_id': 'target', 'text': 'direct'},
            {'recipient_session_id': 'p1', 'text': 'other'},
        ])

    def test_direct_send_uncertain_retry_uses_same_journal_key(self):
        from command_plugin.connector.adapter.interface import CallError
        self.adapter.use_journal(self.home / 'outbound')
        attempts = []
        def peer(tool, action, args, context):
            attempts.append((action, dict(args), dict(context)))
            if len(attempts) == 1:
                raise CallError('mcp_response_unavailable')
            return {'message_id': 'm1', 'delivery_id': 'd1'}
        self.adapter.call = peer
        self.assertIn('accepted by broker', self.call('send peer body'))
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertTrue(attempts[0][2]['idempotency_key'])
        self.assertIn('no active selection', self.call('text again'))
        self.assertEqual(len(attempts), 2)

    def test_direct_send_uses_current_binding_after_selection_was_displaced(self):
        self.call('send'); self.call('select 1')
        self.adapter.current = Binding('logical', 2, self.adapter.scope)
        self.assertIn('accepted by broker to "peer"', self.call('send peer body'))
        self.assertIn('no active selection', self.call('text stale'))
        self.assertEqual(len(self.sends()), 1)

    def test_direct_send_binding_change_after_uncertain_result_stops_retry(self):
        from command_plugin.connector.adapter.interface import CallError
        def lost(context, call_id, action, args):
            self.adapter.calls.append((action, args, 'native', call_id))
            self.adapter.current = Binding('logical', 2, self.adapter.scope)
            raise CallError('mcp_response_unavailable')
        self.adapter.gateway.service.submit_outbound = lost
        self.assertIn('outcome unavailable; session binding changed', self.call('send peer body'))
        self.assertEqual(len(self.sends()), 1)
        self.assertIn('no active selection', self.call('text again'))

    def test_uncertain_result_never_claims_acceptance(self):
        self.adapter.send_result = {'message_id': 'm1'}
        self.call('send'); self.call('select 1')
        result = self.call('text body')
        self.assertIn('outcome unavailable', result)
        self.assertNotIn('accepted by broker', result)
        self.call('text body')
        self.assertEqual(len(self.sends()), 1)

    def test_filtered_lookup_persists_across_pages_and_selects_exact_id(self):
        self.ink.session_cwd = lambda session_id: '/tree with spaces'
        self.assertIn('p1', self.call('list-cwd'))
        self.assertEqual(self.adapter.calls[-1][:2], ('list-cwd', {'cwd': '/tree with spaces'}))
        self.assertIn('p1', self.call('list-machine machine A'))
        self.assertIn('p2', self.call('next'))
        self.assertEqual(self.adapter.calls[-1][:2], ('list-machine', {'machine_name': 'machine A', 'cursor': 'cursor'}))
        self.assertIn('p2', self.call('select 1'))
        self.call('text chosen on second page')
        self.assertEqual(self.sends()[0][1]['recipient_session_id'], 'p2')
    def test_introduction_is_untrusted_single_line(self):
        self.adapter.intro = 'hello\n\x1b[31m@all'
        result = self.call('send')
        self.assertNotIn('\x1b', result)
        self.assertNotIn('@all', result)
        self.assertNotIn('hello\n', result)
    def test_real_outbound_journal_records_one_send(self):
        self.adapter.use_journal(self.home / 'outbound')
        self.call('send'); self.call('select 1')
        result = self.call('text body')
        # Core's send returns both identifiers and no status field.
        self.assertIn('delivery \"d1\"', result)
        self.call('text body')
        self.assertEqual(len(self.sends()), 1)
    def test_response_loss_retries_same_journal_identity_once(self):
        from command_plugin.connector.adapter.interface import CallError
        self.adapter.use_journal(self.home / 'outbound')
        original = self.adapter.call
        attempts = []
        accepted = {}
        def peer(tool, action, args, context):
            if action != 'send':
                return original(tool, action, args, context)
            key = context['idempotency_key']
            attempts.append((key, dict(args), dict(context)))
            accepted.setdefault(key, {'message_id': 'm1', 'delivery_id': 'd1'})
            if len(attempts) == 1:
                raise CallError('mcp_response_unavailable')
            return accepted[key]
        self.adapter.call = peer
        self.call('send'); self.call('select 1')
        self.assertIn('accepted by broker', self.call('text body'))
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(len(accepted), 1)
        self.call('text body')
        self.assertEqual(len(attempts), 2)
    def test_definite_rejection_is_not_retried(self):
        from command_plugin.connector.adapter.interface import ActionNotApplied
        self.adapter.use_journal(self.home / 'outbound')
        original = self.adapter.call
        attempts = []
        def peer(tool, action, args, context):
            if action != 'send':
                return original(tool, action, args, context)
            attempts.append(context['idempotency_key'])
            raise ActionNotApplied('forbidden')
        self.adapter.call = peer
        self.call('send'); self.call('select 1')
        result = self.call('text body')
        self.assertIn('Send not applied: permission denied', result)
        self.assertNotIn('journal', result)
        self.assertEqual(len(attempts), 1)
    def test_uncertain_then_rejected_remains_uncertain(self):
        from command_plugin.connector.adapter.interface import ActionNotApplied, CallError
        journal = self.home / 'outbound'
        self.adapter.use_journal(journal)
        attempts = []
        def peer(tool, action, args, context):
            attempts.append(context['idempotency_key'])
            if len(attempts) == 1:
                raise CallError('mcp_response_unavailable')
            if len(attempts) == 2:
                raise ActionNotApplied('forbidden')
            return self.adapter.send_result
        self.adapter.call = peer
        result = self.call('send peer body')
        self.assertIn('outcome unavailable', result)
        self.assertNotIn('not applied', result)
        self.assertEqual(len(attempts), 2)
        context = self.adapter.current.context(self.adapter.scope)
        reopened = self.adapter.use_journal(journal)
        reopened.recover_outbound({**context, 'incarnation': 2})
        reopened.recover_outbound({**context, 'incarnation': 3})
        self.assertEqual(attempts, [attempts[0]] * 3)
    def test_pre_dispatch_connection_failure_is_not_retried(self):
        from command_plugin.connector.adapter.interface import ActionNotApplied
        journal = self.home / 'outbound'
        self.adapter.use_journal(journal)
        attempts = []
        def peer(tool, action, args, context):
            attempts.append(context['idempotency_key'])
            raise ActionNotApplied('mcp_response_unavailable')
        self.adapter.call = peer
        self.assertIn('Send not applied: connection unavailable', self.call('send peer body'))
        context = self.adapter.current.context(self.adapter.scope)
        self.adapter.use_journal(journal).recover_outbound({**context, 'incarnation': 2})
        self.assertEqual(len(attempts), 1)
    def test_explicit_retry_after_refusal_can_recover_a_lost_response(self):
        from command_plugin.connector.adapter.interface import ActionNotApplied, CallError
        journal = self.home / 'outbound'
        args = {'recipient_session_id': 'peer', 'text': 'body'}
        context = self.adapter.current.context(self.adapter.scope)
        attempts = []
        def peer(tool, action, args, context):
            attempts.append(context['idempotency_key'])
            if len(attempts) == 1:
                raise ActionNotApplied('forbidden')
            if len(attempts) == 2:
                raise CallError('mcp_response_unavailable')
            return self.adapter.send_result
        self.adapter.call = peer
        outbound = self.adapter.use_journal(journal)
        with self.assertRaises(ActionNotApplied):
            outbound.submit_outbound(context, 'call', 'send', args)
        with self.assertRaises(CallError):
            outbound.submit_outbound(context, 'call', 'send', args)
        self.adapter.use_journal(journal).recover_outbound({**context, 'incarnation': 2})
        self.assertEqual(outbound.submit_outbound(context, 'call', 'send', args), self.adapter.send_result)
        self.assertEqual(attempts, [attempts[0]] * 3)
    def test_send_filesystem_failure_does_not_guess_outcome(self):
        def submit(*args):
            raise OSError('private path')
        self.adapter.gateway.service.submit_outbound = submit
        result = self.call('send peer body')
        self.assertIn('outcome unavailable', result)
        self.assertNotIn('private path', result)
    def test_read_failure_reports_the_lookup_without_prescribing_another_tool(self):
        from command_plugin.connector.adapter.interface import ActionNotApplied
        self.call('list-machine shared')
        with patch.object(self.adapter, 'call', side_effect=ActionNotApplied('forbidden')):
            self.assertEqual(self.call('next'), 'Mayhem list-machine failed: permission denied.')
            self.assertEqual(self.call('send'), 'Mayhem list failed: permission denied.')
        with patch.object(self.adapter, 'call', side_effect=OSError('private path')):
            self.assertEqual(self.call('list'), 'Mayhem command unavailable.')
        self.assertEqual(self.sends(), [])
    def test_repeated_loss_stops_after_one_reconciliation(self):
        from command_plugin.connector.adapter.interface import CallError
        self.adapter.use_journal(self.home / 'outbound')
        original = self.adapter.call
        attempts = []
        def peer(tool, action, args, context):
            if action != 'send':
                return original(tool, action, args, context)
            attempts.append(context['idempotency_key'])
            raise CallError('mcp_response_unavailable')
        self.adapter.call = peer
        self.call('send'); self.call('select 1')
        self.assertIn('outcome unavailable', self.call('text body'))
        self.call('text body')
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
    def test_abort_scope_and_fencing(self):
        self.call('send'); self.call('select 1')
        self.assertIn('Blank message', self.call('text   '))
        self.assertIn('no matching Ink', self.call('text body', route='other'))
        self.call('cancel'); self.call('text body')
        self.call('send'); self.call('select 1')
        self.adapter.current = Binding('logical', 2, self.adapter.scope)
        self.assertIn('binding changed', self.call('text body'))
        self.assertEqual(self.sends(), [])
    def test_reconnect_resumes_without_send(self):
        self.call('send'); self.call('select 1')
        self.assertIn('same session', self.call('reconnect'))
        self.assertEqual(self.adapter.current.incarnation, 2)
        self.assertIsNotNone(self.adapter.gateway.ink_reference('native', 'route'))
        self.call('text body')
        self.assertEqual(self.sends(), [])
    def test_first_and_cold_reconnect_each_register_once(self):
        directory = self.home / 'bindings'
        calls = []
        def ops(tool, action, args, context):
            self.assertEqual(action, 'sessions.register')
            calls.append(args)
            return {'session_id': 'logical', 'incarnation': len(calls), 'resume_secret': f's{len(calls)}'}
        self.adapter.call = ops
        self.adapter.binding = BindingStore(directory, self.adapter.scope)
        self.assertIn('new session', self.call('reconnect'))
        self.assertEqual(len(calls), 1)
        self.assertNotIn('resume_session_id', calls[0])
        self.adapter.binding = BindingStore(directory, self.adapter.scope)
        self.assertIn('same session', self.call('reconnect'))
        self.assertEqual(len(calls), 2)
        self.assertEqual((calls[1]['resume_session_id'], calls[1]['resume_secret']), ('logical', 's1'))
        self.assertEqual(self.adapter.gateway.recovered['native'], ('logical', 2))
        self.assertEqual(self.adapter.calls, [])
    def test_separate_session_flows_do_not_cross(self):
        self.open('other', 'other-route')
        self.call('send'); self.call('select 1')
        self.assertIn('no active selection', self.call('text wrong', session='other', route='other-route'))
        self.call('send', session='other', route='other-route')
        self.call('next', session='other', route='other-route')
        self.call('select 1', session='other', route='other-route')
        self.assertIn('accepted', self.call('text first'))
        self.assertIn('accepted', self.call('text second', session='other', route='other-route'))
        self.assertEqual([item[1] for item in self.sends()], [
            {'recipient_session_id': 'p1', 'text': 'first'},
            {'recipient_session_id': 'p2', 'text': 'second'},
        ])
    def test_ink_filter_refreshes_persisted_cwd_and_keeps_it_offline(self):
        from hermes_state import SessionDB

        path = self.home / 'state.db'
        with closing(SessionDB(db_path=path)) as db:
            db.create_session('native', 'tui', cwd='/old')
        self.call('list-cwd')
        self.assertEqual(self.adapter.calls[-1][:2], ('list-cwd', {'cwd': '/old'}))
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE sessions SET cwd='/new' WHERE id='native'")
        self.call('list-cwd')
        self.assertEqual(self.adapter.calls[-1][:2], ('list-cwd', {'cwd': '/new'}))
        path.rename(self.home / 'offline.db')
        self.assertEqual(Adapter(self.home).gateway.host_state.cwd('native'), '/new')

    def test_history_and_changed_folder_survive_restart_without_hermes_db(self):
        from hermes_state import SessionDB

        items = [{'delivery_id': rid, 'payload': {'kind': 'rpc.request', 'operation': 'conversation.ask',
                  'request_id': rid, 'payload': 'question text'}} for rid in ('question', 'auto')]
        for legacy in (False, True):
            with self.subTest(legacy=legacy), tempfile.TemporaryDirectory() as folder:
                profile = Path(folder)
                changed = profile / 'changed'
                changed.mkdir()
                path = profile / 'state.db'
                with closing(SessionDB(db_path=path)) as db:
                    db.create_session('native', 'tui', cwd=str(profile))
                    if legacy:
                        calls = [{'id': 'c', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]
                        db.append_message('native', 'assistant', '', tool_calls=calls)
                        db.append_message('native', 'tool', json.dumps({'items': items}),
                                          tool_name='mayhem', tool_call_id='c')
                first = Adapter(profile)
                store = first.gateway.host_state
                self.assertEqual(store.cwd('native'), str(profile.resolve()))
                store.remember_cwd('native', str(changed))
                if not legacy:
                    store.record_questions('native', 'logical', items)

                def snapshot(adapter):
                    gateway = adapter.gateway
                    state = gateway.host_state
                    self.assertEqual(state.cwd('native'), str(changed.resolve()))
                    ids = state.incoming_requests('native', 'logical')
                    self.assertCountEqual(ids, ['question', 'auto'])
                    text = render_history(gateway.question_history(adapter.current, ids, None, 'native'))
                    self.assertIn('incoming "question": pending', text)
                    self.assertIn('incoming "auto": terminal', text)
                    self.assertTrue(all(action == 'status' for action, *_ in adapter.calls))
                    return text

                before = snapshot(first)
                path.rename(profile / 'offline.db')
                self.assertEqual(snapshot(Adapter(profile)), before)
                self.assertFalse(path.exists())

    def test_history_only_explicit_inbox_own_tool_rows(self):
        class Receiver:
            def request_ids(self, native, logical):
                assert (native, logical) == ('native', 'logical')
                return ['question', 'auto']
        self.adapter.gateway.ink_delivery = Receiver()
        with closing(sqlite3.connect(self.home / 'state.db')) as db, db:
            db.execute('CREATE TABLE messages (id INTEGER PRIMARY KEY, session_id TEXT, role TEXT, tool_name TEXT, tool_call_id TEXT, content TEXT, tool_calls TEXT)')
            def add(session, role, name, call, content, calls=None):
                db.execute('INSERT INTO messages(session_id,role,tool_name,tool_call_id,content,tool_calls) VALUES(?,?,?,?,?,?)', (session, role, name, call, content, calls))
            calls = json.dumps([{'id': 'c1', 'function': {'name': 'mayhem', 'arguments': json.dumps({'action': 'inbox', 'args': {}})}}, {'id': 'c2', 'function': {'name': 'mayhem', 'arguments': json.dumps({'action': 'list', 'args': {}})}}])
            add('native', 'assistant', None, None, None, calls)
            add('native', 'tool', 'mayhem', 'c1', json.dumps({'items': [
                {'delivery_id': 'd1', 'message_id': 'm1', 'payload': 'plain message'},
                {'delivery_id': 'd2', 'message_id': 'm2', 'payload': {
                    'kind': 'rpc.request', 'operation': 'conversation.ask',
                    'request_id': 'question', 'payload': 'secret peer body'}},
                {'delivery_id': 'd3', 'message_id': 'm3', 'payload': {
                    'kind': 'rpc.request', 'operation': 'other', 'request_id': 'not-question'}}]}))
            add('native', 'tool', 'mayhem', 'c2', json.dumps({'items': [{'delivery_id': 'not-inbox'}]}))
            add('native', 'user', 'mayhem', 'c1', json.dumps({'items': [{'delivery_id': 'not-tool'}]}))
            add('other', 'tool', 'mayhem', 'c1', json.dumps({'items': [{'delivery_id': 'other'}]}))
        result = self.call('history')
        self.assertIn('outgoing \"r1\": pending', result)
        self.assertIn('outgoing \"r2\": terminal', result)
        self.assertIn('outgoing \"r3\": uncertain', result)
        self.assertIn('incoming \"question\": pending', result)
        self.assertEqual(result.count('incoming \"question\"'), 1)
        self.assertIn('incoming \"auto\": terminal', result)
        for forbidden in ('secret peer body', 'plain message', 'incoming \"d1\"', 'not-question', 'not-inbox', 'not-tool', 'incoming \"other\"'):
            self.assertNotIn(forbidden, result)
        self.assertEqual(self.sends(), [])

    def test_history_bad_outbound_journal_keeps_independent_incoming(self):
        from command_plugin.connector.adapter.interface import CallError

        class Receiver:
            def request_ids(self, native, logical):
                self.assert_bound = (native, logical)
                return ['auto', 'question']

        self.adapter.use_journal(self.home)
        receiver = Receiver()
        context = self.adapter.current.context(self.adapter.scope)
        path = self.adapter.gateway.service._journal._path(context)
        calls = []

        def status(tool, action, args, actual_context):
            calls.append((tool, action, args, actual_context))
            if args['request_id'] == 'question':
                raise CallError('forbidden')
            return {'request_id': args['request_id'], 'status': 'succeeded'}

        self.adapter.call = status
        for corruption in ('not-sqlite', 'bad-json', 'missing-id', 'wrong-shape'):
            with self.subTest(corruption=corruption):
                path.unlink(missing_ok=True)
                if corruption == 'not-sqlite':
                    path.write_bytes(b'not a sqlite database')
                else:
                    receipt = {'bad-json': '{', 'missing-id': '{}', 'wrong-shape': '[]'}[corruption]
                    with closing(sqlite3.connect(path)) as db, db:
                        db.execute('CREATE TABLE intent (action TEXT, receipt TEXT, sender TEXT, scope TEXT)')
                        db.execute('INSERT INTO intent VALUES (?, ?, ?, ?)',
                                   ('ask', receipt, context['session_id'], json.dumps(context['scope'], sort_keys=True)))
                path.chmod(0o600)
                before = path.read_bytes()
                calls.clear()
                result = render_history(self.adapter.gateway.question_history(self.adapter.current, ['question'], receiver, 'native'))
                self.assertEqual(result, 'Mayhem history:\noutgoing: unavailable\n'
                                         'incoming "auto": terminal\nincoming "question": unavailable')
                self.assertEqual(receiver.assert_bound, ('native', 'logical'))
                self.assertEqual(calls, [('mayhem', 'status', {'request_id': rid}, context)
                                         for rid in ('auto', 'question')])
                self.assertEqual(path.read_bytes(), before)

    def test_history_outbound_filesystem_failure_and_incoming_sources(self):
        class Receiver:
            def request_ids(self, native, logical):
                raise sqlite3.OperationalError('unreadable')

        with patch.object(self.adapter.gateway.service, 'request_ids', side_effect=OSError('unreadable')):
            result = render_history(self.adapter.gateway.question_history(self.adapter.current, ['question'], Receiver(), 'native'))
            self.assertIn('outgoing: unavailable', result)
            self.assertIn('automatic incoming: unavailable', result)
            self.assertIn('incoming "question": pending', result)
            result = render_history(self.adapter.gateway.question_history(self.adapter.current, None, None, 'native'))
            self.assertIn('incoming: unavailable', result)

    def test_history_outbound_call_error_is_not_masked(self):
        from command_plugin.connector.adapter.interface import CallError

        with patch.object(self.adapter.gateway.service, 'request_ids', side_effect=CallError('forbidden')):
            with self.assertRaises(CallError):
                self.adapter.gateway.question_history(self.adapter.current, ['question'], None, 'native')


if __name__ == '__main__':
    unittest.main()
