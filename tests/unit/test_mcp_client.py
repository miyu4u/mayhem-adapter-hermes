"""MCP client lifecycle with a transport that has no HTTP semantics."""

from contextlib import contextmanager
import unittest

from mayhem_interconnect_adapter_hermes.connector.mcp.client import MCPClient
from mayhem_interconnect_adapter_hermes.connector.mcp.transports.interface import MCPError


class ScriptedTransport:
    def __init__(self, respond):
        self.respond = respond
        self.sessions = []
        self.closed = []
        self.open_exchanges = set()
        self.messages = []

    def open_session(self):
        session = object()
        self.sessions.append(session)
        return session

    @contextmanager
    def exchange(self, session, message, *, protocol, timeout, cancel):
        exchange = object()
        self.open_exchanges.add(exchange)
        self.messages.append((session, protocol, message))
        try:
            yield self.respond(message)
        finally:
            self.open_exchanges.remove(exchange)

    def close_session(self, session):
        self.closed.append(session)


class MCPClientTests(unittest.TestCase):
    def test_failed_initialized_notification_retires_session_without_dispatching_tool(self):
        reject = True

        def respond(message):
            if message["method"] == "initialize":
                return iter([{"jsonrpc": "2.0", "id": message["id"],
                              "result": {"protocolVersion": "2025-11-25"}}])
            if message["method"] == "notifications/initialized":
                if reject:
                    raise MCPError("mcp_unavailable", retry_after=3)
                return iter(())
            return iter([{"jsonrpc": "2.0", "id": message["id"], "result": {"tools": []}}])

        transport = ScriptedTransport(respond)
        client = MCPClient(transport)
        with self.assertRaises(MCPError) as failure:
            client.call_tool("example", {})
        self.assertEqual((failure.exception.code, failure.exception.retry_after, failure.exception.not_applied),
                         ("mcp_unavailable", 3, True))
        self.assertEqual(transport.closed, transport.sessions)
        self.assertFalse(transport.open_exchanges)
        self.assertEqual([message["method"] for _, _, message in transport.messages],
                         ["initialize", "notifications/initialized"])

        reject = False
        self.assertEqual(client.list_tools(), {"tools": []})
        new_session = transport.sessions[1]
        self.assertEqual([(session, protocol, message["method"]) for session, protocol, message
                          in transport.messages[2:]], [
            (new_session, None, "initialize"),
            (new_session, "2025-11-25", "notifications/initialized"),
            (new_session, "2025-11-25", "tools/list"),
        ])
        self.assertFalse(transport.open_exchanges)

    def test_matching_id_with_invalid_envelope_releases_exchange_without_replay(self):
        def respond(message):
            method = message["method"]
            if method == "notifications/initialized":
                return
            request_id = message["id"]
            if method == "initialize":
                yield {"jsonrpc": "2.0", "id": request_id, "result": {"protocolVersion": "2025-03-26"}}
            else:
                yield {"jsonrpc": "1.0", "id": request_id, "result": {"accepted": True}}
                yield {"jsonrpc": "2.0", "id": request_id, "result": {"accepted": True}}

        transport = ScriptedTransport(respond)
        client = MCPClient(transport)
        with self.assertRaisesRegex(MCPError, "^mcp_invalid_response$") as failure:
            client.call_tool("example", {})
        self.assertFalse(failure.exception.not_applied)
        self.assertFalse(transport.open_exchanges)
        self.assertEqual(sum(message["method"] == "tools/call" for _, _, message in transport.messages), 1)
