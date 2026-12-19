from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase

from hermes_state import SessionDB
from persistence.conversation.messages import TranscriptRead, TranscriptView
from persistence_assembly import open_persistence_reader
from mayhem_interconnect_adapter_hermes.gateway.host_state import HostStateStore


class TranscriptEvidenceTests(TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.home / 'state.db'
        with closing(SessionDB(db_path=self.path)) as db:
            db.create_session('n', 'tui')

    def reopen(self):
        return HostStateStore(self.home, {'workspace': 'w', 'profile': 'p'})

    def public_row(self, row_id):
        with open_persistence_reader(self.home, patience_s=.25) as reader:
            request = TranscriptRead(view=TranscriptView.ALL, include_lineage=False)
            return next(row for row in reader.messages.read_transcript('n', request) if int(row.id) == row_id)

    def insert(self, role, **fields):
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(f"INSERT INTO messages(session_id,role,timestamp,{','.join(fields)}) "
                              f"VALUES ('n',?,1,{','.join('?' for _ in fields)})",
                              (role, *fields.values())).lastrowid

    def test_card_and_pull_reject_conflicting_display_text(self):
        for first, second in [('body', 'wrong'), ('wrong', 'body')]:
            metadata = ('{"plugin_card":{"plugin_id":"mayhem","card_id":"d"},'
                        f'"display_text":"{first}","display_text":"{second}"}}')
            card = self.insert('user', content='card', display_kind='plugin_card', display_metadata=metadata)
            self.insert('user', content='typed', api_content='typed\n\noffer')
            row = dict(native='n', kind='card', floor=card-1, delivery='d', body='body', card=card, offer='offer')
            self.assertIsNone(self.reopen()._witness(row))
            self.assertEqual(self.public_row(card).display_metadata['display_text'], second)
        valid = json.dumps({'plugin_card': {'plugin_id': 'mayhem', 'card_id': 'd'}, 'display_text': 'body'})
        clean = self.insert('user', content='card', display_kind='plugin_card', display_metadata=valid)
        self.assertEqual(self.public_row(clean).display_metadata, self.public_row(card).display_metadata)
        row.update(card=clean, floor=clean-1)
        self.assertIsNone(self.reopen()._witness(row))
        witness = self.insert('user', content='typed', api_content='typed\n\noffer')
        self.assertEqual(self.reopen()._witness(row), witness)

    def test_push_requires_exact_stored_body(self):
        row = dict(native='n', kind='wake', body='body', floor=0)
        for text in ('\x00json:"body"', '\x00json:"body'):
            stored = self.insert('user', display_kind='internal_notification', content=text)
            self.assertEqual(self.public_row(stored).content, 'body' if text.endswith('"') else text)
            self.assertIsNone(self.reopen()._witness(row))
        expected = self.insert('user', display_kind='internal_notification', content='body')
        self.assertEqual(self.reopen()._witness(row), expected)

    def test_pull_requires_offer_after_exact_stored_user_text(self):
        metadata = json.dumps({'plugin_card': {'plugin_id': 'mayhem', 'card_id': 'd'}, 'display_text': 'body'})
        card = self.insert('user', content='card', display_kind='plugin_card', display_metadata=metadata)
        row = dict(native='n', kind='card', floor=0, delivery='d', body='body', card=card, offer='offer')
        api = 'typed\n\noffer'
        encoded = self.insert('user', content='\x00json:"typed"', api_content=api)
        self.assertIsNone(self.reopen()._witness(row))
        plain = self.insert('user', content='typed', api_content=api)
        for stored in (encoded, plain):
            message = self.public_row(stored)
            self.assertEqual(message.content, 'typed')
            self.assertEqual(message.api_content, api)
        self.assertEqual(self.reopen()._witness(row), plain)

    def test_topic_read_rejects_conflicting_delivery_and_encoded_results(self):
        args = {'action': 'topics.read', 'args': {'subscription_id': 'sub'}}
        calls = [{'id': 'c', 'function': {'name': 'mayhem_topics', 'arguments': json.dumps(args)}}]
        self.insert('assistant', tool_calls=json.dumps(calls))
        valid = '{"items":[{"delivery_id":"d"}]}'
        for content in ('\x00json:' + json.dumps(valid), '\x00json:{',
                        '{"items":[{"delivery_id":"other","delivery_id":"d"}]}',
                        '{"items":[{"delivery_id":"d","delivery_id":"other"}]}'):
            stored = self.insert('tool', tool_name='mayhem_topics', tool_call_id='c', content=content)
            if content.startswith('\x00json:'):
                self.assertEqual(self.public_row(stored).content, valid if content.endswith('"') else content)
            self.assertIsNone(self.reopen().topic_read_evidence('n', 'sub', 'd'))

    def test_exact_assistant_call_does_not_prove_result_encoding(self):
        calls = json.dumps([{'id': 'c', 'function': {'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}])
        result = json.dumps({'items': [{'delivery_id': 'd', 'payload': {
            'kind': 'rpc.request', 'operation': 'conversation.ask', 'request_id': 'q', 'payload': 'hello'}}]})
        with closing(SessionDB(db_path=self.path)) as db:
            db.create_session('encoded', 'tui')
        for native, body, expected in [('n', result, ['q']), ('encoded', '\x00json:' + json.dumps(result), [])]:
            with self.subTest(native=native):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("INSERT INTO messages(session_id,role,timestamp,tool_calls) VALUES(?,'assistant',1,?)",
                               (native, calls))
                    db.execute("INSERT INTO messages(session_id,role,timestamp,tool_name,tool_call_id,content) "
                               "VALUES(?,'tool',2,'mayhem','c',?)", (native, body))
                with open_persistence_reader(self.home, patience_s=.25) as reader:
                    request = TranscriptRead(view=TranscriptView.ALL, include_lineage=False)
                    assistant, tool = reader.messages.read_transcript(native, request)
                    self.assertEqual(assistant.role, 'assistant')
                    self.assertTrue(assistant.tool_calls)
                    raw, = reader.messages.transcript_tool_calls_before([native], int(assistant.id) + 1, limit=1)
                    self.assertEqual(raw[0], calls)
                    self.assertEqual(tool.tool_call_id, json.loads(raw[0])[0]['id'])
                    self.assertEqual(tool.content, result)
                self.assertEqual(self.reopen().incoming_requests(native, native), expected)

    def test_legacy_import_and_manual_receipt_reject_ambiguous_inputs(self):
        result = json.dumps({'items': [{'delivery_id': 'd', 'payload': {
            'kind': 'rpc.request', 'operation': 'conversation.ask', 'request_id': 'q', 'payload': 'hello'}}]})
        for i, text in enumerate(('\x00json:' + json.dumps(result), '\x00json:{', '{"items":[],' + result[1:])):
            call = str(i)
            self.insert('assistant', tool_calls=json.dumps([{'id': call, 'function': {
                'name': 'mayhem', 'arguments': '{"action":"inbox"}'}}]))
            stored = self.insert('tool', tool_name='mayhem', tool_call_id=call, content=text)
            self.assertEqual(self.public_row(stored).content, result if i == 0 else text)
            self.assertFalse(self.reopen().observe_inbox('n', call, ('d',)))
        ambiguous = self.insert('assistant', tool_calls='[{"id":"wrong","id":"c","function":'
                                '{"name":"mayhem","arguments":"{\\"action\\":\\"inbox\\"}"}}]')
        self.assertEqual(self.public_row(ambiguous).tool_calls[0]['id'], 'c')
        self.insert('tool', tool_name='mayhem', tool_call_id='c', content=result)
        self.assertEqual(self.reopen().incoming_requests('n', 'logical'), [])
