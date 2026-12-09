"""MCP negotiation, JSON-RPC correlation, and logical session ownership."""

from contextlib import nullcontext
from threading import Lock
from typing import Generic, TypeVar
from uuid import uuid4

from .transports.interface import Cancellation, MCPError, MCPTransport, SessionExpired

_Session = TypeVar("_Session")


class MCPClient(Generic[_Session]):
    def __init__(self, transport: MCPTransport[_Session]):
        self._transport = transport
        self._lock = Lock()
        self._ordinary_lock = Lock()
        self._active: tuple[_Session, str] | None = None

    def _request(self, session, protocol, method, params=None, *, timeout: float = 2, cancel=None) -> dict:
        message = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        message["id"] = uuid4().hex
        with self._transport.exchange(session, message, protocol=protocol, timeout=timeout, cancel=cancel) as packets:
            for packet in packets:
                if not isinstance(packet, dict) or packet.get("id") != message["id"]:
                    continue
                if packet.get("jsonrpc") != "2.0" or not isinstance(packet.get("result"), dict):
                    break
                return packet["result"]
            raise MCPError("mcp_invalid_response")

    def _connection(self, cancel):
        with self._lock:
            if cancel is not None:
                cancel.check()
            if self._active is not None:
                return self._active
            session = self._transport.open_session()
            try:
                result = self._request(session, None, "initialize", {
                    "protocolVersion": "2025-03-26", "capabilities": {},
                    "clientInfo": {"name": "mayhem-hermes", "version": "0.1.0"},
                }, cancel=cancel)
                protocol = result.get("protocolVersion")
                if not isinstance(protocol, str) or protocol not in ("2025-03-26", "2025-06-18", "2025-11-25"):
                    raise MCPError("mcp_unsupported_protocol")
                notification = {"jsonrpc": "2.0", "method": "notifications/initialized"}
                with self._transport.exchange(session, notification, protocol=protocol, timeout=2, cancel=cancel):
                    pass
            except MCPError as error:
                self._transport.close_session(session)
                raise MCPError(error.code, error.retry_after, not_applied=True) from None
            self._active = (session, protocol)
            return self._active

    def _execute(self, method, params, *, timeout: float = 2, cancel=None):
        # Preserve ordinary call ordering without holding that lock for an inbox wait.
        with self._ordinary_lock if cancel is None else nullcontext():
            active = self._connection(cancel)
            session, protocol = active
            try:
                result = self._request(session, protocol, method, params, timeout=timeout, cancel=cancel)
            except SessionExpired:
                with self._lock:
                    if self._active is active:
                        self._active = None
                        self._transport.close_session(session)
                raise
            if cancel is not None:
                cancel.check()
            return result

    def list_tools(self, *, cancel: Cancellation | None = None) -> dict:
        return self._execute("tools/list", {}, cancel=cancel)

    def call_tool(self, tool: str, arguments: dict, *, timeout: float = 2,
                  cancel: Cancellation | None = None) -> dict:
        return self._execute("tools/call", {"name": tool, "arguments": arguments}, timeout=timeout, cancel=cancel)
