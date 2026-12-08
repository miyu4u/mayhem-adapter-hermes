"""Polling policy and receiver cancellation contracts."""
import unittest
from threading import Event, Thread
from time import monotonic, sleep
from unittest.mock import Mock

from mayhem_interconnect_adapter_hermes.binding import Binding
from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError
from mayhem_interconnect_adapter_hermes.receiver import Receiver, _Lane


class PollingTests(unittest.TestCase):
    def receiver(self, *, tick=None, **options):
        return Receiver(tick=tick or Mock(), heartbeat=Mock(), attach=Mock(), pending=Mock(return_value=False),
                        **options)

    def test_independent_backoffs_and_retry_floor(self):
        lane = _Lane('native', 'key', None)
        self.assertEqual([lane.interval('idle'), lane.interval('idle')], [1, 2])
        self.assertEqual([lane.interval('error', 7), lane.interval('error')], [7, 2])
        self.assertEqual(lane.interval('idle'), 4)
        self.assertEqual(lane.interval('error'), 1)
        self.assertEqual(lane.interval('items'), 1)
        self.assertEqual(lane.interval('idle'), 1)

    def test_retry_after_blocks_auto_but_not_manual(self):
        tick = Mock(side_effect=CallError('mcp_unavailable', 60))
        binding = Binding('logical', 1, {})
        receiver = self.receiver(tick=tick, adaptive=True)
        try:
            receiver.start('native', 'route', binding)
            lane = receiver.lanes['native']
            before = monotonic()
            while lane.due <= before and monotonic() - before < 2:
                sleep(0.005)
            self.assertGreater(lane.due - monotonic(), 59)
            due = lane.due
            fetch = Mock(return_value={'items': []})
            claim = Mock(side_effect=lambda _lane, page, _call_id: page)
            self.assertEqual(receiver.manual('native', binding, fetch, claim), {'items': []})
            fetch.assert_called_once_with()
            self.assertEqual(lane.due, due)
            tick.assert_called_once_with(receiver, lane)
        finally:
            receiver.close()

    def test_only_first_page_waits_and_errors_propagate(self):
        client = Mock()
        receiver = self.receiver(wait_ms=2000)
        lane = _Lane('n', 'k', None)
        handle = client.prepare_inbox_wait.return_value
        handle.run.return_value = {'items': []}
        prepare = lambda: client.prepare_inbox_wait({'session_id': 's'}, 2000)
        read = lambda cursor: client.read_inbox({'session_id': 's'}, cursor)
        self.assertEqual(receiver.fetch(lane, prepare, read), {'items': []})
        client.prepare_inbox_wait.assert_called_once_with({'session_id': 's'}, 2000)
        lane.cursor = 'next'
        receiver.fetch(lane, prepare, read)
        client.read_inbox.assert_called_once_with({'session_id': 's'}, 'next')
        lane.cursor = None
        handle.run.side_effect = CallError('mcp_forbidden')
        with self.assertRaisesRegex(CallError, 'mcp_forbidden'):
            receiver.fetch(lane, prepare, read)
        self.assertIsNone(lane.poll)
        client.read_inbox.assert_called_once()

    def test_catalog_unavailable_or_missing_wait_schema_falls_back_immediately(self):
        for catalog in (MCPError('mcp_forbidden'), {'tools': []}):
            with self.subTest(catalog=catalog):
                mcp = Mock()
                if isinstance(catalog, Exception):
                    mcp.list_tools.side_effect = catalog
                else:
                    mcp.list_tools.return_value = catalog
                mcp.call_tool.return_value = {'structuredContent': {'items': []}}
                adapter = MCPAdapter(mcp)
                context = {'session_id': 's'}
                self.assertEqual(adapter.prepare_inbox_wait(context, 100).run(), {'items': []})
                call = mcp.call_tool.call_args
                self.assertEqual(call.args, ('mayhem', {'action': 'inbox', 'args': {}, 'context': context}))

    def test_cancel_during_catalog_prevents_fallback_exchange(self):
        mcp = Mock()
        started, release = Event(), Event()
        def catalog(*, cancel):
            started.set()
            release.wait(2)
            cancel.check()
        mcp.list_tools.side_effect = catalog
        handle = MCPAdapter(mcp).prepare_inbox_wait({}, 100)
        errors = []
        def run():
            try:
                handle.run()
            except CallError as error:
                errors.append(error.code)
        worker = Thread(target=run)
        worker.start()
        try:
            self.assertTrue(started.wait(2))
            handle.cancel()
        finally:
            release.set()
            worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, ['poll_interrupted'])
        mcp.call_tool.assert_not_called()

    def test_rejected_wait_falls_back_and_is_not_retried(self):
        mcp = Mock()
        mcp.list_tools.return_value = {'tools': [{'name': 'mayhem', 'inputSchema': {'oneOf': [
            {'properties': {'action': {'const': 'inbox'}, 'args': {'properties': {
                'wait_ms': {'type': 'integer', 'maximum': 1000}}}}}
        ]}}]}
        mcp.call_tool.side_effect = [
            {'isError': True, 'structuredContent': {'code': 'invalid_input'}},
            {'structuredContent': {'items': []}},
            {'structuredContent': {'items': []}},
        ]
        adapter = MCPAdapter(mcp)
        adapter.prepare_inbox_wait({}, 2000).run()
        adapter.prepare_inbox_wait({}, 2000).run()
        args = [call.args[1]['args'] for call in mcp.call_tool.call_args_list]
        self.assertEqual(args, [{'wait_ms': 1000}, {}, {}])
        mcp.list_tools.assert_called_once()

    def test_cancellation_before_run_and_during_wait(self):
        client = Mock()
        receiver = self.receiver(wait_ms=100)
        lane = _Lane('n', 'k', None)
        handle = client.prepare_inbox_wait.return_value
        lane.cancel()
        with self.assertRaisesRegex(CallError, 'poll_interrupted'):
            receiver.fetch(lane, client.prepare_inbox_wait, client.read_inbox)
        handle.cancel.assert_called_once_with()
        handle.run.assert_not_called()

        lane = _Lane('n', 'k', None)
        started, release = Event(), Event()
        def run():
            started.set()
            release.wait(2)
            return {'items': []}
        handle.reset_mock()
        handle.run.side_effect = run
        errors = []
        def fetch():
            try:
                receiver.fetch(lane, client.prepare_inbox_wait, client.read_inbox)
            except CallError as error:
                errors.append(error.code)
        worker = Thread(target=fetch)
        worker.start()
        try:
            self.assertTrue(started.wait(2))
            lane.cancel()
            handle.cancel.assert_called_once_with()
        finally:
            release.set()
            worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, ['poll_interrupted'])
        self.assertIsNone(lane.poll)

    def test_completed_wait_cannot_deliver_after_manual_cancellation(self):
        client = Mock()
        receiver = self.receiver(wait_ms=100)
        lane = _Lane('n', 'k', None)
        handle = client.prepare_inbox_wait.return_value
        def completed_after_manual_started():
            # The exchange has completed its last cancellation check, but the
            # manual reader entered before the receiver detached the handle.
            with receiver.changed:
                lane.manual_readers += 1
                lane.poll.cancel()
            return {'items': [{'delivery_id': 'held'}]}
        handle.run.side_effect = completed_after_manual_started
        with self.assertRaisesRegex(CallError, 'poll_interrupted'):
            receiver.fetch(lane, client.prepare_inbox_wait, client.read_inbox)
        handle.cancel.assert_called_once_with()
        self.assertIsNone(lane.poll)
