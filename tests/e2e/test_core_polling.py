"""Receiver cancellation against a disposable Mayhem Core."""
import importlib
import json
import multiprocessing
import sqlite3
import os
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from contextlib import ExitStack, closing
from pathlib import Path

from mayhem_interconnect_adapter_hermes.binding import Binding
from mayhem_interconnect_adapter_hermes.main import create_gateway, create_receiver
from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.streamable_http import StreamableHTTPTransport


from core_layout import core_fixtures
from mayhem_interconnect_adapter_hermes.receiver import _Lane


def reconcile(root, port, ctx, mode, phase):
    client = MCPAdapter(MCPClient(StreamableHTTPTransport(f'http://127.0.0.1:{port}/mcp', root / 'adapter-token')))
    binding = Binding(ctx['session_id'], ctx['incarnation'], ctx['scope'])
    gateway = create_gateway(root, ctx['scope'], 'receipt fixture', client)
    store = gateway.host_state
    if mode == 'topic':
        subscription = (root / 'subscription').read_text()
        if phase == 'claim':
            page = client.read_topic(ctx, subscription, {})
            (root / 'claimed').write_text(json.dumps(page))
            os._exit(71)
        delivery_id = json.loads((root / 'claimed').read_text())['items'][0]['delivery_id']
        evidence = store.topic_read_evidence('native', subscription, delivery_id)
        if phase == 'before':
            assert evidence is None
            return
        assert evidence is not None
        result = client.ack_topic(ctx, subscription, delivery_id, evidence)
        assert result['delivery_id'] == delivery_id and result['stage'] == 'delivered', result
        (root / phase).write_text(json.dumps([delivery_id, result['stage'], evidence]))
        if phase == 'lost':
            os._exit(72)
        return
    delivery = Delivery(gateway.service, store, gateway.registry, start_turn=mode == 'wake')

    def dispatch(text, delivery, key):
        with (root / 'posted').open('a') as output:
            json.dump([text, delivery], output)
        return True if mode == 'wake' else {'ok': True}

    route = gateway.registry.open('ink', 'key', 'native', binding=(binding.session_id, binding.incarnation),
                                  deliver=dispatch)
    lane = _Lane('native', 'key', binding, route)
    delivery.attach(lane)
    if phase == 'claim':
        page = client.read_inbox(ctx)
        if mode == 'manual':
            claimed = delivery.claim_manual(lane, page, 'call')
            (root / 'claimed').write_text(json.dumps(claimed))
        else:
            delivery.auto(lane, page['items'])
        os._exit(71)

    if phase == 'before':
        page = client.read_inbox(ctx)
        assert len(page['items']) == 1
        if mode != 'manual':
            delivery.auto(lane, page['items'])
        else:
            assert not delivery.claim_manual(lane, page, 'second')['items']
    ack = gateway.service.ack_delivery

    def submit(context, delivery_id, stage, evidence):
        assert phase != 'before', 'premature ACK'
        result = ack(context, delivery_id, stage, evidence)
        assert result['delivery_id'] == delivery_id and result['stage'] == stage, result
        (root / phase).write_text(json.dumps([delivery_id, stage, evidence]))
        if phase == 'lost':
            os._exit(72)
        return result

    gateway.service.ack_delivery = submit
    delivery._reconcile(lane, ctx)
    if phase == 'before' and mode == 'card':
        ready = Barrier(2)
        def pull():
            ready.wait(timeout=3)
            return delivery.context(lane)
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(pull) for _ in range(2)]
            offers = [job.result() for job in jobs]
        assert offers.count(None) == 1
        offer = next(filter(None, offers))
        (root / 'offer').write_text(offer)
    if phase == 'retry':
        assert not store.pending('native')
        assert not delivery.context(lane)


def history_snapshot(root, port, ctx, phase):
    client = MCPAdapter(MCPClient(StreamableHTTPTransport(f'http://127.0.0.1:{port}/mcp', root / 'adapter-token')))
    gateway = create_gateway(root, ctx['scope'], 'history fixture', client)
    binding = Binding(ctx['session_id'], ctx['incarnation'], ctx['scope'])
    store = gateway.host_state
    if phase == 'initial':
        assert store.cwd('native') == str(root.resolve())
        store.remember_cwd('native', str(root / 'changed'))
    ids = store.incoming_requests('native', binding.session_id)
    rows = gateway.question_history(binding, ids, None, 'native')
    (root / phase).write_text(json.dumps([store.cwd('native'), rows]))


class CorePollingTests(unittest.TestCase):
    @unittest.skipUnless(os.getenv('MAYHEM_BIN_DIR'), 'requires isolated Core binaries')
    def test_history_across_processes_without_transcript(self):
        from hermes_state import SessionDB
        fixture = str(core_fixtures())
        sys.path.insert(0, fixture)
        self.addCleanup(sys.path.remove, fixture)

        class HistoryCore(importlib.import_module('polling_acceptance').Core):
            def spawn(self, stack, name):
                path = self.root / 'credentials'
                config = json.loads(path.read_text())
                config['credentials'][0]['grants'][0]['invoke'].append({
                    'tool': 'mayhem', 'action': 'status', 'resource': {'kind': 'request', 'relation': 'rpc_party'}})
                path.write_text(json.dumps(config))
                super().spawn(stack, name)

        for legacy in (False, True):
            with self.subTest(legacy=legacy), ExitStack() as stack:
                core = HistoryCore(stack, Path(os.environ['MAYHEM_BIN_DIR']))
                root = core.root
                (root / 'changed').mkdir()
                token = root / 'adapter-token'
                token.touch(mode=0o600)
                token.write_text(core.tokens[0])
                ctx = core.register(0, host_kind='hermes', capabilities=['conversation.ask'])
                sender = core.register(1)
                pending, answered = [core.call(1, 'ask', {'recipient_session_id': ctx['session_id'],
                    'text': key}, sender, key=key)['request_id'] for key in ('pending', 'answered')]
                page = core.call(0, 'inbox', {}, ctx)
                path = root / 'state.db'
                with closing(SessionDB(db_path=path)) as db:
                    db.create_session('native', 'tui', cwd=str(root))
                    if legacy:
                        calls = [{'id': 'call', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]
                        db.append_message('native', 'assistant', '', tool_calls=calls)
                        db.append_message('native', 'tool', json.dumps(page), tool_name='mayhem', tool_call_id='call')
                    else:
                        from mayhem_interconnect_adapter_hermes.gateway.host_state import HostStateStore
                        HostStateStore(root, ctx['scope']).record_questions('native', ctx['session_id'], page['items'])

                def snapshot(phase, expected):
                    child = multiprocessing.get_context('spawn').Process(target=history_snapshot,
                        args=(root, core.port, ctx, phase))
                    child.start()
                    child.join(12)
                    if child.is_alive():
                        child.kill()
                        child.join()
                    self.assertEqual(child.exitcode, 0)
                    cwd, rows = json.loads((root / phase).read_text())
                    self.assertEqual(cwd, str((root / 'changed').resolve()))
                    self.assertCountEqual(rows, [['incoming', pending, 'pending'], ['incoming', answered, expected]])

                snapshot('initial', 'pending')
                core.call(0, 'reply', {'request_id': answered, 'text': 'done'}, ctx)
                snapshot('replied', 'terminal')
                path.rename(root / 'offline.db')
                snapshot('offline', 'terminal')
                self.assertFalse(path.exists())

    @unittest.skipUnless(os.getenv('MAYHEM_BIN_DIR'), 'requires isolated Core binaries')
    def test_process_loss_around_persistence_and_core_ack(self):
        from hermes_state import SessionDB
        fixture = str(core_fixtures())
        sys.path.insert(0, fixture)
        self.addCleanup(sys.path.remove, fixture)
        Core = importlib.import_module('polling_acceptance').Core
        for mode in ('wake', 'card', 'manual', 'topic'):
            with self.subTest(mode=mode), ExitStack() as stack:
                core = Core(stack, Path(os.environ['MAYHEM_BIN_DIR']))
                root = core.root
                token = root / 'adapter-token'
                token.touch(mode=0o600)
                token.write_text(core.tokens[0])
                ctx = core.register(0, host_kind='hermes', capabilities=['messages.receipt.context_enqueued'])
                if mode == 'topic':
                    sub = core.call(0, 'topics.subscribe', {'topic': 'test'}, ctx)['subscription_id']
                    (root / 'subscription').write_text(sub)
                    sent = core.call(1, 'topics.publish', {'topic': 'test', 'payload_type': 'text',
                                                         'payload': mode}, core.register(1))['deliveries'][0]
                else:
                    sent = core.call(1, 'send', {'recipient_session_id': ctx['session_id'], 'text': mode},
                                     core.register(1), key='message')
                path = root / 'state.db'
                with closing(SessionDB(db_path=path)) as db:
                    db.create_session('native', 'tui')
                    if mode == 'topic':
                        request = {'action': 'topics.read', 'args': {'subscription_id': sub}}
                        calls = [{'id': 'call', 'function': {'name': 'mayhem_topics', 'arguments': json.dumps(request)}}]
                        db.append_message('native', 'assistant', '', tool_calls=calls)

                def run(phase, code=0):
                    child = multiprocessing.get_context('spawn').Process(target=reconcile,
                        args=(root, core.port, ctx, mode, phase))
                    child.start()
                    child.join(12)
                    if child.is_alive():
                        child.kill()
                        child.join()
                    self.assertEqual(child.exitcode, code, phase)

                run('claim', 71)
                if mode in ('wake', 'card'):
                    text, delivery = json.loads((root / 'posted').read_text())
                    self.assertEqual(delivery, sent['delivery_id'])
                if mode == 'card':
                    metadata = {'plugin_card': {'plugin_id': 'mayhem', 'card_id': delivery}, 'display_text': text}
                    with closing(sqlite3.connect(path)) as db, db:
                        db.execute("INSERT INTO messages(session_id,role,timestamp,display_kind,display_metadata) "
                                   "VALUES('native','user',1,'plugin_card',?)", (json.dumps(metadata),))
                run('before')
                with closing(sqlite3.connect(path)) as db, db:
                    if mode in ('manual', 'topic'):
                        tool = 'mayhem_topics' if mode == 'topic' else 'mayhem'
                        row = db.execute("INSERT INTO messages(session_id,role,timestamp,tool_name,tool_call_id,content) "
                                         "VALUES('native','tool',2,?,'call',?)", (tool, (root / 'claimed').read_text()))
                    elif mode == 'card':
                        row = db.execute("INSERT INTO messages(session_id,role,timestamp,content,api_content) "
                                         "VALUES('native','user',2,'typed',?)", ('typed\n\n' + (root / 'offer').read_text(),))
                    else:
                        row = db.execute("INSERT INTO messages(session_id,role,timestamp,display_kind,content) "
                                         "VALUES('native','user',2,'internal_notification',?)", (text,))
                run('lost', 72)
                pending = (core.call(0, 'topics.read', {'subscription_id': sub}, ctx) if mode == 'topic'
                           else core.call(0, 'inbox', {}, ctx))
                self.assertEqual(pending['items'], [])
                run('retry')
                if mode in ('wake', 'card'):
                    self.assertEqual(json.loads((root / 'posted').read_text()), [text, delivery])
                self.assertEqual((root / 'lost').read_text(), (root / 'retry').read_text())
                delivery_id, stage, evidence = json.loads((root / 'retry').read_text())
                self.assertEqual(delivery_id, sent['delivery_id'])
                self.assertEqual(stage, 'delivered' if mode in ('manual', 'topic') else 'context_enqueued')
                self.assertEqual(evidence['native_row_id'], str(row.lastrowid))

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
