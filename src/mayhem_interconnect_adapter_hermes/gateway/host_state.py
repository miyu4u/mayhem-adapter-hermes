"""Private Hermes receive journals and read-only native transcript evidence."""

from collections import Counter
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import stat
from uuid import uuid4

from ..binding import BindingError, private_state_path, read_private_json, save_private_json
from ..connector.adapter.interface import CallError
from ..display import nonblank, normalized_cwd
from ..inbox import _unique_object, observe_inbox, topic_read_evidence
from ..surface.discord.contracts import ROUTE_IDS


class _ReceiveJournal:
    _claimed = "SELECT 1 FROM intent WHERE logical=? AND delivery=?"

    def __init__(self, path):
        self.path = path

    @contextmanager
    def journal(self):
        base = self.path.parent.parent
        base.mkdir(mode=0o700, exist_ok=True)
        if base.is_symlink():
            raise ValueError("invalid receive directory")
        directory = self.path.parent
        directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700
                or info.st_uid != os.getuid()):
            raise ValueError("receive directory must be private")
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_uid != os.getuid() or info.st_nlink != 1):
                raise ValueError("receive journal must be private")
        finally:
            os.close(fd)
        try:
            with closing(sqlite3.connect(self.path, timeout=1)) as db:
                db.row_factory = sqlite3.Row
                self._schema(db)
                yield db
        except sqlite3.Error as error:
            raise OSError("receive journal unavailable") from error

    def _schema(self, db):
        db.execute("""CREATE TABLE IF NOT EXISTS intent (
            logical TEXT NOT NULL, delivery TEXT NOT NULL, native TEXT NOT NULL, kind TEXT NOT NULL,
            body TEXT, floor INTEGER NOT NULL, card INTEGER, offer TEXT, witness INTEGER,
            call_id TEXT, done INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(logical, delivery))""")
        db.execute("CREATE INDEX IF NOT EXISTS pending ON intent(native, logical) WHERE done=0")
        db.execute("""CREATE TABLE IF NOT EXISTS owner (
            logical TEXT PRIMARY KEY, native TEXT NOT NULL, incarnation INTEGER NOT NULL)""")
        db.execute("""CREATE TABLE IF NOT EXISTS question (
            native TEXT NOT NULL, logical TEXT NOT NULL, request_id TEXT NOT NULL,
            PRIMARY KEY(native,logical,request_id))""")

    def attach(self, lane):
        with self.journal() as db, db:
            # A capability belongs to just one native conversation, even across restarts.
            changed = db.execute("""INSERT INTO owner VALUES(?,?,?) ON CONFLICT(logical) DO UPDATE SET
                incarnation=excluded.incarnation WHERE native=excluded.native AND incarnation<=excluded.incarnation""",
                                 (lane.binding.session_id, lane.native, lane.binding.incarnation)).rowcount
            if not changed:
                raise CallError("stale_incarnation")

    @staticmethod
    def _current(db, lane):
        if not db.execute("SELECT 1 FROM owner WHERE logical=? AND native=? AND incarnation=?",
                          (lane.binding.session_id, lane.native, lane.binding.incarnation)).fetchone():
            raise CallError("stale_incarnation")

    def verify_owner(self, lane):
        with self.journal() as db:
            self._current(db, lane)

    def unclaimed(self, lane, counts):
        # Replayed pages are common while ACKs are pending. Avoid rendering and
        # taking a write transaction per duplicate; the later claim is authoritative.
        with self.journal() as db:
            self._current(db, lane)
            return {delivery for delivery, count in counts.items() if count == 1
                    and not db.execute(self._claimed, (lane.binding.session_id, delivery)).fetchone()}

    @staticmethod
    def _question(db, native, logical, item):
        payload = item.get("payload")
        if (isinstance(payload, dict) and payload.get("kind") == "rpc.request"
                and payload.get("operation") == "conversation.ask" and nonblank(payload.get("request_id"))
                and isinstance(payload.get("payload"), str)):
            db.execute("INSERT OR IGNORE INTO question VALUES(?,?,?)",
                       (native, logical, payload["request_id"]))

    def request_ids(self, native, logical):
        if not self.path.exists():
            return []
        with self.journal() as db:
            return [row[0] for row in db.execute("SELECT request_id FROM question WHERE native=? AND logical=? "
                                                 "ORDER BY rowid", (native, logical))]

    def pending(self, native):
        if not os.path.lexists(self.path):
            return False
        try:
            with self.journal() as db:
                return db.execute("SELECT 1 FROM intent WHERE native=? AND done=0 LIMIT 1",
                                  (native,)).fetchone() is not None
        except (OSError, ValueError):
            return True  # Keep the credentials for an unreadable journal.


class DiscordStateStore(_ReceiveJournal):
    _claimed = "SELECT 1 FROM post WHERE logical=? AND delivery=?"

    def _schema(self, db):
        super()._schema(db)
        db.execute("""CREATE TABLE IF NOT EXISTS interaction (application_id TEXT NOT NULL, id TEXT NOT NULL,
                      PRIMARY KEY(application_id,id))""")
        db.execute("""CREATE TABLE IF NOT EXISTS listen (command_id TEXT PRIMARY KEY, native TEXT NOT NULL,
                      logical TEXT NOT NULL, incarnation INTEGER NOT NULL)""")
        db.execute("""CREATE TABLE IF NOT EXISTS post (logical TEXT NOT NULL, delivery TEXT NOT NULL,
                      message_id TEXT, verified INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(logical,delivery))""")

    def claim(self, application_id, interaction_id):
        with self.journal() as db, db:
            return bool(db.execute("INSERT OR IGNORE INTO interaction VALUES(?,?)",
                                   (application_id, interaction_id)).rowcount)

    def record_listen(self, interaction_id, native, logical, incarnation):
        with self.journal() as db, db:
            db.execute("INSERT INTO listen VALUES(?,?,?,?)", (interaction_id, native, logical, incarnation))

    def claim_post(self, lane, item):
        with self.journal() as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._current(db, lane)
            first = db.execute("INSERT OR IGNORE INTO post(logical,delivery) VALUES(?,?)",
                               (lane.binding.session_id, item["delivery_id"])).rowcount
            if first:
                self._question(db, lane.native, lane.binding.session_id, item)
            return bool(first)

    def record_post(self, logical, delivery, message_id, verified):
        with self.journal() as db, db:
            db.execute("UPDATE post SET message_id=?,verified=? WHERE logical=? AND delivery=?",
                       (message_id, verified, logical, delivery))


class HostStateStore(_ReceiveJournal):
    def __init__(self, home, scope):
        self.home = Path(home)
        self.scope = scope
        digest = sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
        super().__init__(self.home / "mayhem" / "receive" / (digest + ".sqlite"))

    def discord(self, settings):
        key = [self.scope, settings["hermes_profile"], *(settings[name] for name in ROUTE_IDS)]
        digest = sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()
        return DiscordStateStore(self.home / "mayhem" / "discord" / (digest + ".sqlite"))

    def registration_receipt(self):
        return read_private_json(self.home / "mayhem" / "discord-command.json", limit=4096)

    def _receipt_path(self, native):
        return private_state_path(self.home / "mayhem" / "bindings", self.scope, native, ".receipts.json")

    def load_receipts(self, native):
        value = read_private_json(self._receipt_path(native))
        if value is None:
            return []
        if not isinstance(value, list):
            raise BindingError("invalid receipt journal")
        return value

    def save_receipts(self, native, entries):
        path = self._receipt_path(native)
        if entries:
            save_private_json(path, entries)
        else:
            path.unlink(missing_ok=True)

    def observe_inbox(self, native, call_id, delivery_ids):
        return observe_inbox(self.home, native, call_id, delivery_ids)

    def topic_read_evidence(self, native, subscription_id, delivery_id):
        return topic_read_evidence(self.home, native, subscription_id, delivery_id)

    @contextmanager
    def _transcript(self):
        path = self.home / "state.db"
        if path.is_symlink():
            raise ValueError("invalid Hermes database")
        try:
            with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=.25)) as db:
                yield db
        except sqlite3.Error as error:
            raise OSError("native transcript unavailable") from error

    @contextmanager
    def _reader(self):
        from persistence import PersistenceError
        from persistence_assembly import open_persistence_reader

        if (self.home / "state.db").is_symlink():
            raise ValueError("invalid Hermes database")
        try:
            with open_persistence_reader(self.home, patience_s=.25) as reader:
                yield reader
        except (PersistenceError, sqlite3.Error) as error:
            raise OSError("native transcript unavailable") from error

    def _cwd_path(self, native):
        return private_state_path(self.home / "mayhem" / "bindings", self.scope, native, ".cwd.json")

    def remember_cwd(self, native, cwd):
        cwd = normalized_cwd(cwd)
        if cwd:
            # A live turn may already have moved ahead of the persisted session.
            self._cache_cwd(native, cwd, self._stored_cwd(native))

    def _cache_cwd(self, native, cwd, stored):
        try:
            save_private_json(self._cwd_path(native), {"cwd": cwd, "stored": stored})
        except (BindingError, OSError):
            pass  # A failed cache write must not block discovery.

    def cwd(self, native):
        try:
            known = read_private_json(self._cwd_path(native))
        except (BindingError, OSError):
            known = None
        # Old caches contain just the path, with no baseline for a live override.
        cached = normalized_cwd(known.get("cwd") if isinstance(known, dict) else known)
        stored = self._stored_cwd(native)
        if not stored:
            return cached
        if cached and isinstance(known, dict) and known.get("stored") == stored:
            return cached
        self._cache_cwd(native, stored, stored)
        return stored

    def _stored_cwd(self, native):
        if not (self.home / "state.db").is_file():
            return None
        try:
            with self._reader() as reader:
                row = reader.sessions.get(native)
                return normalized_cwd(row.cwd) if row else None
        except (OSError, ValueError):
            return None

    def record_questions(self, native, logical, items):
        if not isinstance(items, list):
            return
        with self.journal() as db, db:
            for item in items:
                if (isinstance(item, dict) and nonblank(item.get("delivery_id"))
                        and item.get("recipient_session_id", logical) == logical):
                    self._question(db, native, logical, item)

    def incoming_requests(self, native, logical):
        """Import addressed requests once per binding; keep unaddressed history with its first owner."""
        with self.journal() as db, db:
            # The original native-only marker identifies the owner of pre-recipient rows.
            db.execute("CREATE TABLE IF NOT EXISTS history_import (native TEXT PRIMARY KEY, logical TEXT NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS history_import_session (
                native TEXT NOT NULL, logical TEXT NOT NULL, PRIMARY KEY(native,logical))""")
            # The original per-session pass only corrected the first owner's rows.
            db.execute("""CREATE TABLE IF NOT EXISTS history_import_session_v2 (
                native TEXT NOT NULL, logical TEXT NOT NULL, PRIMARY KEY(native,logical))""")
            if not db.execute("SELECT 1 FROM history_import_session_v2 WHERE native=? AND logical=?",
                              (native, logical)).fetchone():
                legacy = self._legacy_requests(native)
                if legacy is None:
                    if not db.execute("""SELECT 1 FROM history_import WHERE native=?1 AND logical=?2
                                         UNION ALL SELECT 1 FROM history_import_session
                                         WHERE native=?1 AND logical=?2""", (native, logical)).fetchone():
                        return self.request_ids(native, logical) or None
                elif db.execute("INSERT OR IGNORE INTO history_import_session_v2 VALUES(?,?)", (native, logical)).rowcount:
                    db.execute("INSERT OR IGNORE INTO history_import VALUES(?,?)", (native, logical))
                    owner = db.execute("SELECT logical FROM history_import WHERE native=?", (native,)).fetchone()[0]
                    # Only an unambiguous recipient can displace existing owners.
                    db.execute("CREATE INDEX IF NOT EXISTS question_request ON question(native,request_id)")
                    db.executemany("DELETE FROM question WHERE native=? AND request_id=? AND logical<>?",
                                   ((native, rid, next(iter(targets))) for rid, targets in legacy.items()
                                    if len(targets) == 1))
                    # An unaddressed transcript cannot override or extend existing ownership.
                    owned = {row[0] for row in db.execute(
                        "SELECT request_id FROM question WHERE native=?", (native,))}
                    # The transcript may go offline before another recipient opens history.
                    db.executemany("INSERT OR IGNORE INTO question VALUES(?,?,?)",
                                   ((native, next(iter(targets), owner), rid)
                                    for rid, targets in sorted(legacy.items())
                                    if len(targets) == 1 or (not targets and rid not in owned)))
        return self.request_ids(native, logical)

    def _legacy_requests(self, native):
        """Only count inbox results correlated to an explicit assistant tool call."""
        if not (self.home / "state.db").is_file():
            return None
        try:
            with self._transcript() as host:
                rows = host.execute("""SELECT m.tool_call_id, m.content,
                    (SELECT a.tool_calls FROM messages a WHERE a.session_id=m.session_id
                     AND a.role='assistant' AND a.id<m.id ORDER BY a.id DESC LIMIT 1)
                    FROM messages m WHERE m.session_id=? AND m.role='tool' AND m.tool_name='mayhem'
                    AND m.tool_call_id IS NOT NULL ORDER BY m.id""", (native,)).fetchall()
        except (OSError, ValueError):
            return None
        recipients = {}
        for call_id, content, calls in rows:
            try:
                calls = json.loads(calls, object_pairs_hook=_unique_object)
                matches = [c for c in calls if isinstance(c, dict) and c.get("id") == call_id]
                if len(matches) != 1:
                    continue
                function = matches[0]["function"]
                request = json.loads(function["arguments"], object_pairs_hook=_unique_object)
                if function.get("name") != "mayhem" or request.get("action") != "inbox":
                    continue
                result = json.loads(content, object_pairs_hook=_unique_object)
                if not isinstance(result, dict) or result.get("isError") is True or "error" in result:
                    continue
                if "structuredContent" in result:
                    if "items" in result:
                        continue
                    result = result["structuredContent"]
                for item in result.get("items", []):
                    if not isinstance(item, dict):
                        continue
                    payload = item.get("payload")
                    if (isinstance(payload, dict) and payload.get("kind") == "rpc.request"
                            and payload.get("operation") == "conversation.ask" and nonblank(payload.get("request_id"))):
                        recipient = item.get("recipient_session_id")
                        if "recipient_session_id" in item and not nonblank(recipient):
                            continue
                        targets = recipients.setdefault(payload["request_id"], set())
                        if recipient is not None:
                            targets.add(recipient)
            except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
                continue
        return recipients

    def _floor(self, native):
        if not os.path.lexists(self.home / "state.db"):
            return 0
        from persistence.conversation.messages import TranscriptRead, TranscriptView

        with self._reader() as reader:
            request = TranscriptRead(view=TranscriptView.ALL, include_lineage=False, latest=True, limit=1)
            rows = reader.messages.read_transcript(native, request)
            return int(rows[0].id) if rows else 0

    def claim_auto(self, lane, item, kind, text):
        logical, delivery = lane.binding.session_id, item["delivery_id"]
        with self.journal() as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._current(db, lane)
            if db.execute(self._claimed, (logical, delivery)).fetchone():
                return False
            first = db.execute("INSERT OR IGNORE INTO intent(logical,delivery,native,kind,body,floor) "
                               "VALUES(?,?,?,?,?,?)", (logical, delivery, lane.native, kind, text,
                                                       self._floor(lane.native))).rowcount
            if first:
                self._question(db, lane.native, lane.binding.session_id, item)
            return bool(first)

    def manual_only(self, logical, delivery):
        with self.journal() as db, db:
            db.execute("UPDATE intent SET kind='manual_only',body=NULL WHERE logical=? AND delivery=? "
                       "AND kind IN ('card','wake') AND done=0", (logical, delivery))

    def claim_manual(self, lane, items, call_id):
        """Claim the complete manual page at one owner-checked write boundary."""
        native, logical = lane.native, lane.binding.session_id
        held = False
        try:
            floor = self._floor(native)
        except (OSError, ValueError):
            # Don't let an old tool row become evidence when the host DB recovers.
            floor = (1 << 63) - 1
            held = bool(items)
        counts = Counter(i["delivery_id"] for i in items if isinstance(i, dict) and nonblank(i.get("delivery_id")))
        kept = []
        with self.journal() as db, db:
            db.execute("BEGIN IMMEDIATE")
            if lane.cancelled.is_set():
                raise CallError("stale_incarnation")
            self._current(db, lane)
            for item in items:
                if not isinstance(item, dict) or not nonblank(d := item.get("delivery_id")):
                    kept.append(item)
                    continue
                if counts[d] != 1 or item.get("recipient_session_id", logical) != logical:
                    held = True
                    continue
                first = db.execute("""INSERT INTO intent(logical,delivery,native,kind,floor,call_id)
                    VALUES(?,?,?,'manual',?,?) ON CONFLICT(logical,delivery) DO UPDATE SET
                    kind='manual',floor=excluded.floor,call_id=excluded.call_id
                    WHERE intent.kind='manual_only' AND intent.native=excluded.native""",
                                   (logical, d, native, floor, call_id)).rowcount
                if first:
                    self._question(db, lane.native, lane.binding.session_id, item)
                    kept.append(item)
                else:
                    held |= db.execute("SELECT done=0 FROM intent WHERE logical=? AND delivery=?",
                                       (logical, d)).fetchone()[0]
            if not held:
                held = db.execute("SELECT 1 FROM intent WHERE native=? AND logical=? AND done=0 AND "
                                  "(kind!='manual' OR call_id IS NOT ?) LIMIT 1",
                                  (native, logical, call_id)).fetchone() is not None
        return kept, held

    @staticmethod
    def _card(host, row):
        found = host.execute("""SELECT id, display_metadata FROM messages WHERE session_id=? AND role='user' AND id>?
            AND display_kind='plugin_card' AND json_valid(display_metadata) AND
            json_extract(display_metadata,'$.plugin_card.plugin_id')='mayhem' AND
            json_extract(display_metadata,'$.plugin_card.card_id')=? AND
            json_extract(display_metadata,'$.display_text')=? LIMIT 2""",
                             (row["native"], row["floor"], row["delivery"], row["body"])).fetchall()
        if len(found) != 1:
            return None
        # SQLite's json_extract accepts the first occurrence of a duplicate key.
        card_id, metadata = found[0]
        try:
            json.loads(metadata, object_pairs_hook=_unique_object)
        except (TypeError, ValueError, RecursionError):
            return None
        return card_id

    def offer_context(self, lane):
        parts = []
        with self.journal() as db, self._transcript() as host, db:
            db.execute("BEGIN IMMEDIATE")
            self._current(db, lane)
            rows = db.execute("SELECT * FROM intent WHERE native=? AND logical=? AND kind='card' "
                              "AND done=0 AND offer IS NULL ORDER BY rowid", (lane.native, lane.binding.session_id))
            for row in rows:
                card = self._card(host, row)
                if card is None:
                    continue
                # The random offer tag is independent of user/peer text and the card metadata.
                offer = "Mayhem context " + uuid4().hex + "\n" + row["body"]
                if db.execute("UPDATE intent SET card=?,offer=? WHERE logical=? AND delivery=? AND offer IS NULL",
                              (card, offer, row["logical"], row["delivery"])).rowcount:
                    parts.append(offer)
                if len(parts) >= 4:
                    break
            if lane.cancelled.is_set():
                db.rollback()
                return None
        return "\n\n".join(parts) if parts else None

    def candidates(self, lane, after, limit):
        with self.journal() as db:
            self._current(db, lane)
            return db.execute("SELECT rowid,* FROM intent WHERE logical=? AND native=? AND done=0 AND rowid>? "
                              "AND (kind IN ('manual','wake') OR offer IS NOT NULL) ORDER BY rowid LIMIT ?",
                              (lane.binding.session_id, lane.native, after, limit)).fetchall()

    def _witness(self, row):
        native, body = row["native"], row["body"]
        if row["kind"] == "manual":
            matches = self.observe_inbox(native, row["call_id"], (row["delivery"],))
            if matches and int(matches[0].row_id) > row["floor"]:
                return int(matches[0].row_id)
            return None
        with self._transcript() as host:
            if row["kind"] == "wake":
                matches = host.execute("""SELECT id FROM messages WHERE session_id=? AND id>? AND role='user'
                    AND display_kind='internal_notification' AND content=?
                    AND (api_content IS NULL OR api_content=content OR
                         substr(api_content,1,length(content)+2)=content||char(10,10)) LIMIT 2""",
                                       (native, row["floor"], body)).fetchall()
            elif row["kind"] == "card" and row["offer"] and self._card(host, row) == row["card"]:
                # Only the host-appended region of the user row can prove consumption.
                matches = host.execute("""SELECT id FROM messages WHERE session_id=? AND id>? AND role='user'
                    AND coalesce(display_kind,'')='' AND typeof(content)='text' AND typeof(api_content)='text'
                    AND substr(api_content,1,length(content)+2)=content||char(10,10)
                    AND instr(substr(api_content,length(content)+1)||char(10,10), char(10,10)||?||char(10,10))>0
                    LIMIT 2""", (native, row["card"], row["offer"])).fetchall()
            else:
                return None
            return matches[0][0] if len(matches) == 1 else None

    def pin_witness(self, lane, row):
        witness = self._witness(row)
        if witness is None or (row["witness"] is not None and row["witness"] != witness):
            return None
        with self.journal() as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._current(db, lane)
            if row["witness"] is None:
                if not db.execute("UPDATE intent SET witness=? WHERE rowid=? AND done=0 AND witness IS NULL",
                                  (witness, row["rowid"])).rowcount:
                    return None
            elif not db.execute("SELECT 1 FROM intent WHERE rowid=? AND done=0 AND witness=?",
                                (row["rowid"], witness)).fetchone():
                return None
        return witness

    def complete(self, lane, row, witness):
        with self.journal() as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._current(db, lane)
            db.execute("UPDATE intent SET done=1,body=NULL,offer=NULL WHERE rowid=? AND witness=? AND done=0",
                       (row["rowid"], witness))
