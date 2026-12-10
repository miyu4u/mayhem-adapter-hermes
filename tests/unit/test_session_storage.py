import unittest
from unittest.mock import MagicMock, Mock

from mayhem_interconnect_adapter_hermes.session_storage import SessionInterface, SessionStorage


class SessionStorageTests(unittest.TestCase):
    def setUp(self):
        self.primary = Mock(spec=SessionInterface)
        self.legacy = Mock(spec=SessionInterface)
        self.handle = object()
        for adapter in (self.primary, self.legacy):
            adapter.open.return_value = MagicMock()
            adapter.open.return_value.__enter__.return_value = self.handle

    def test_primary_is_lazy_and_preferred(self):
        self.primary.agent_kwargs.return_value = {"persistence": self.handle}
        with SessionStorage(self.legacy, self.primary) as storage:
            self.primary.open.assert_not_called()
            self.assertEqual(storage.agent_kwargs(), {"persistence": self.handle})
            storage.agent_kwargs()
            self.primary.open.assert_called_once()
            self.legacy.open.assert_not_called()
        self.primary.open.return_value.__exit__.assert_called_once()
        self.legacy.open.return_value.__exit__.assert_not_called()

    def test_absent_primary_uses_legacy(self):
        self.legacy.agent_kwargs.return_value = {"session_db": self.handle}
        with SessionStorage(self.legacy, None) as storage:
            self.assertEqual(storage.agent_kwargs(), {"session_db": self.handle})

    def test_import_failure_falls_back(self):
        self.primary.open.side_effect = ImportError("new API not installed")
        with SessionStorage(self.legacy, self.primary) as storage:
            self.assertEqual(storage.agent_kwargs(), self.legacy.agent_kwargs.return_value)
        self.legacy.open.return_value.__exit__.assert_called_once()

    def test_call_error_falls_back_and_closes_both_handles(self):
        self.primary.agent_kwargs.side_effect = RuntimeError("failed call")
        with SessionStorage(self.legacy, self.primary) as storage:
            self.assertEqual(storage.agent_kwargs(), self.legacy.agent_kwargs.return_value)
        self.primary.open.return_value.__exit__.assert_called_once()
        self.legacy.open.return_value.__exit__.assert_called_once()

    def test_double_failure_preserves_primary_error(self):
        primary_error = RuntimeError("primary failure")
        self.primary.open.side_effect = primary_error
        self.legacy.open.side_effect = RuntimeError("legacy failure")
        with SessionStorage(self.legacy, self.primary) as storage:
            with self.assertRaisesRegex(RuntimeError, "legacy failure") as caught:
                storage.agent_kwargs()
        self.assertIs(caught.exception.__cause__, primary_error)

    def test_closed_storage_cannot_reopen(self):
        with SessionStorage(self.legacy, self.primary) as storage:
            pass
        with self.assertRaises(RuntimeError):
            storage.agent_kwargs()
        self.primary.open.assert_not_called()