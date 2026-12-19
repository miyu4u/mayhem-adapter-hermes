"""Compare SQLite evidence with the public reader on disposable native rows."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from hermes_state import SessionDB
from persistence.conversation.messages import TranscriptRead, TranscriptView
from persistence_assembly import open_persistence_reader


def probe(home):
    path = home / 'state.db'
    with closing(SessionDB(db_path=path)) as db:
        db.create_session('n', 'tui')
    samples = [
        ('assistant', 'tool_calls', '[{"id":"a","function":{"name":"mayhem"}}]',
         '[{"id":"b","id":"a","function":{"name":"mayhem"}}]'),
        ('user', 'display_metadata', '{"display_text":"card"}',
         '{"display_text":"other","display_text":"card"}'),
        ('user', 'content', 'Mayhem message', '\x00json:"Mayhem message"'),
        ('tool', 'content', '{"items":[]}', '\x00json:' + json.dumps('{"items":[]}')),
    ]
    with closing(sqlite3.connect(path)) as db, db:
        for role, field, first, second in samples:
            for value in (first, second):
                db.execute(f'INSERT INTO messages(session_id, role, timestamp, {field}) VALUES(?,?,?,?)',
                           ('n', role, 1, value))
        gap = db.execute("INSERT INTO messages(session_id,role,timestamp,content) "
                         "VALUES('n','assistant',2,'no calls')").lastrowid
        result = db.execute("INSERT INTO messages(session_id,role,timestamp,tool_name,tool_call_id,content) "
                            "VALUES('n','tool',3,'mayhem','a','{}')").lastrowid
    with open_persistence_reader(home, patience_s=.25) as reader:
        rows = reader.messages.read_transcript('n', TranscriptRead(view=TranscriptView.ALL, include_lineage=False))
        assert len(rows) == 2 * len(samples) + 2
        for i, (role, field, first, second) in enumerate(samples):
            values = [getattr(row, field) for row in rows[2*i:2*i+2]]
            print(json.dumps(dict(role=role, field=field, raw=[first, second], public=values,
                                  distinct=values[0] != values[1])))
        previous = next(row for row in reversed(rows) if row.role == 'assistant' and row.id < result)
        assert previous.id == gap and not previous.tool_calls
        calls = reader.messages.transcript_tool_calls_before(['n'], result, limit=1)
        print(json.dumps(dict(previous_assistant=gap, result=result, previous_calls=previous.tool_calls,
                              stored_calls=calls, preserved_duplicate=calls[0][0] == samples[0][3] if calls else False)))


if __name__ == '__main__':
    with TemporaryDirectory() as folder:
        probe(Path(folder))
