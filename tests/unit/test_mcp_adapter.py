"""Mayhem result and dispatch certainty at the public adapter boundary."""

import unittest
from unittest.mock import Mock

from mayhem_interconnect_adapter_hermes.connector.adapter.interface import ActionNotApplied, CallError
from mayhem_interconnect_adapter_hermes.connector.adapter.mcp_adapter import MCPAdapter
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError


CONTEXT = {"scope": {"workspace": "w", "profile": "p"}, "session_id": "s", "incarnation": 1}


class MCPAdapterTests(unittest.TestCase):
    def test_send_distinguishes_definite_rejection_from_unknown_outcome(self):
        cases = (
            ("connection refused", MCPError("mcp_response_unavailable", not_applied=True),
             "mcp_response_unavailable", True, 0),
            ("response lost", MCPError("mcp_response_unavailable"), "mcp_response_unavailable", False, 0),
            ("backoff", MCPError("mcp_unavailable", retry_after=7), "mcp_unavailable", False, 7),
            ("key conflict", {"isError": True, "structuredContent": {"code": "idempotency_conflict"}},
             "idempotency_conflict", True, 0),
            ("invalid receipt", {"structuredContent": []}, "mcp_invalid_response", False, 0),
        )
        for name, response, code, not_applied, retry_after in cases:
            with self.subTest(case=name):
                peer = Mock()
                if isinstance(response, Exception):
                    peer.call_tool.side_effect = response
                else:
                    peer.call_tool.return_value = response
                with self.assertRaises(CallError) as failure:
                    MCPAdapter(peer).send(CONTEXT, "recipient", "text", "key")
                error = failure.exception
                self.assertEqual((error.code, isinstance(error, ActionNotApplied), error.retry_after),
                                 (code, not_applied, retry_after))

    def test_inbox_rejects_oversize_error_without_usable_resume_cursor(self):
        for cursor in (None, " ", 42):
            with self.subTest(cursor=cursor):
                details = {"code": "inbox_item_too_large", "delivery_id": "blocked", "message_id": "original"}
                if cursor is not None:
                    details["resume_cursor"] = cursor
                peer = Mock()
                peer.call_tool.return_value = {"isError": True, "structuredContent": details}
                with self.assertRaisesRegex(CallError, "^mcp_invalid_response$") as failure:
                    MCPAdapter(peer).read_inbox(CONTEXT)
                self.assertNotIsInstance(failure.exception, ActionNotApplied)
