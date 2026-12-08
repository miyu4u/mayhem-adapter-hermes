import os
import tempfile
import unittest
from pathlib import Path

from mayhem_interconnect_adapter_hermes.service.outbound_journal import OutboundJournal


class OutboundJournalTests(unittest.TestCase):
    context = {"scope": {"workspace": "w", "profile": "p"}, "session_id": "sender"}
    args = {"recipient_session_id": "peer", "text": "fixture question"}

    def test_missing_journal_is_not_created_by_reads_or_settlement(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        journal = OutboundJournal(root / "outbound")
        self.assertEqual(journal.pending(self.context), [])
        self.assertEqual(journal.request_ids(self.context), [])
        with self.assertRaises(FileNotFoundError):
            journal.settle(self.context, "missing")
        self.assertEqual(list(root.iterdir()), [])

    def test_all_access_rejects_unprivate_journal_state(self):
        for damage in ("directory mode", "directory symlink", "file mode", "symlink", "hard link", "fifo"):
            with self.subTest(damage=damage), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                directory = root / "outbound"
                journal = OutboundJournal(directory)
                key, _, _, _ = journal.begin(self.context, "call", "ask", self.args)
                path, = directory.glob("*.sqlite")
                original = path
                if damage == "directory mode":
                    directory.chmod(0o755)
                elif damage == "directory symlink":
                    saved = directory.rename(root / "saved")
                    directory.symlink_to(saved, target_is_directory=True)
                    original = saved / path.name
                elif damage == "file mode":
                    path.chmod(0o644)
                elif damage == "hard link":
                    os.link(path, root / "extra-link")
                else:
                    original = path.rename(root / "saved.sqlite")
                    if damage == "symlink":
                        path.symlink_to(original)
                    else:
                        os.mkfifo(path, 0o600)

                before = original.read_bytes()
                for method, args in [
                    (journal.begin, ("other-call", "ask", self.args)),
                    (journal.pending, ()),
                    (journal.settle, (key, {"request_id": "req"})),
                    (journal.request_ids, ()),
                ]:
                    with self.subTest(method=method.__name__), self.assertRaises((OSError, ValueError)):
                        method(self.context, *args)
                self.assertEqual(original.read_bytes(), before)
