"""Durable write-ahead intents for one logical Broker sender."""

import hashlib
import json
import os
import sqlite3
import stat
from contextlib import closing, contextmanager
from pathlib import Path

from ..connector.adapter.interface import CallError


class OutboundJournal:
    def __init__(self, directory: Path):
        self.directory = directory

    def _path(self, context):
        identity = [context["scope"]["workspace"], context["scope"]["profile"], context["session_id"]]
        return self.directory / (hashlib.sha256(json.dumps(identity).encode()).hexdigest() + ".sqlite")

    @contextmanager
    def _connect(self, context, *, create=False):
        path = self._path(context)
        flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            if self.directory.parent.is_symlink():
                raise ValueError("invalid outbound directory")
            if create:
                self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            info = self.directory.lstat()
            if (not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700
                    or info.st_uid != os.getuid()):
                raise ValueError("outbound directory must be private")
            fd = os.open(path, flags | (os.O_CREAT if create else 0), 0o600)
        except FileNotFoundError:
            if create:
                raise
            yield None
            return
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_uid != os.getuid() or info.st_nlink != 1):
                raise ValueError("outbound journal must be private")
        finally:
            os.close(fd)
        with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=rw", uri=True)) as db:
            yield db

    def begin(self, context, call_id, action, args):
        identity = json.dumps([context["session_id"], call_id], separators=(",", ":"))
        key = hashlib.sha256(identity.encode()).hexdigest()
        with self._connect(context, create=True) as db:
            assert db is not None
            db.execute("""CREATE TABLE IF NOT EXISTS intent (
                key TEXT PRIMARY KEY, action TEXT NOT NULL, target TEXT NOT NULL, body TEXT NOT NULL,
                scope TEXT NOT NULL, sender TEXT NOT NULL, receipt TEXT, pending INTEGER NOT NULL DEFAULT 1
            )""")
            scope = json.dumps(context["scope"], sort_keys=True)
            values = (action, args["recipient_session_id"], args["text"], scope, context["session_id"])
            with db:
                first = db.execute("INSERT OR IGNORE INTO intent(key,action,target,body,scope,sender) "
                                   "VALUES (?,?,?,?,?,?)", (key, *values)).rowcount == 1
                row = db.execute("SELECT action,target,body,scope,sender,receipt,pending FROM intent WHERE key=?",
                                 (key,)).fetchone()
                if values != row[:5]:
                    raise CallError("idempotency_conflict")
                retry_refused = action == "send" and row[5] is None and not row[6]
                if retry_refused:
                    db.execute("UPDATE intent SET pending=1 WHERE key=?", (key,))
            return key, first, retry_refused, row[5]

    def pending(self, context):
        with self._connect(context) as db:
            if db is None:
                return []
            return db.execute("SELECT key,action,target,body FROM intent "
                              "WHERE pending=1 AND receipt IS NULL AND action IN ('send','ask') AND sender=? AND scope=?",
                              (context["session_id"], json.dumps(context["scope"], sort_keys=True))).fetchall()

    def settle(self, context, key, receipt=None):
        with self._connect(context) as db:
            if db is None:
                raise FileNotFoundError("outbound journal is missing")
            with db:
                if receipt is None:
                    db.execute("UPDATE intent SET pending=0 WHERE key=?", (key,))
                else:
                    db.execute("UPDATE intent SET receipt=?,pending=0 WHERE key=?", (json.dumps(receipt), key))

    def request_ids(self, context):
        with self._connect(context) as db:
            if db is None:
                return []
            return [json.loads(receipt)["request_id"] for (receipt,) in db.execute(
                "SELECT receipt FROM intent WHERE action='ask' AND receipt IS NOT NULL AND sender=? AND scope=?",
                (context["session_id"], json.dumps(context["scope"], sort_keys=True)))]
