"""Bounded MCP Streamable HTTP exchanges for trusted plugin settings."""

import http.client
import json
import os
import re
import socket
import stat
from contextlib import closing, contextmanager, nullcontext, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit

from .interface import Cancellation, MCPError, SessionExpired


def read_token(path: Path) -> str:
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as token_file:
            info = os.fstat(token_file.fileno())
            if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_uid != os.getuid() or not 0 < info.st_size <= 4096):
                raise ValueError
            token = token_file.read(4097).decode("ascii").rstrip("\n")
            if not re.fullmatch(r"[!-~]{1,4096}", token):
                raise ValueError
            return token
    except (OSError, ValueError):
        raise MCPError("invalid_bearer_file", not_applied=True) from None


def retry_floor(value):
    if not value:
        return 0
    try:
        if value.isascii() and value.isdecimal():
            return float(value)
        return max(0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return 0


@dataclass
class _HTTPSession:
    session_id: str | None = None
    closed: bool = False


class StreamableHTTPTransport:
    def __init__(self, endpoint: str, token_file: Path):
        self._url = urlsplit(endpoint)
        host = self._url.hostname
        if (self._url.scheme not in {"http", "https"} or not host
                or self._url.username or self._url.password or self._url.query or self._url.fragment
                or self._url.path != "/mcp"
                or (self._url.scheme == "http" and host not in {"127.0.0.1", "::1"})
                or not token_file.is_absolute()):
            raise MCPError("invalid_mcp_configuration", not_applied=True)
        self._host = host
        self._token_file = token_file

    def open_session(self) -> _HTTPSession:
        return _HTTPSession()

    def close_session(self, session: _HTTPSession) -> None:
        # Exchanges own their own connections; retiring a session does not interrupt them.
        session.closed = True

    @contextmanager
    def exchange(self, session: _HTTPSession, message: dict, *, protocol: str | None,
                 timeout: float, cancel: Cancellation | None):
        if cancel is not None:
            cancel.check()
        if session.closed:
            raise SessionExpired()
        session_id = session.session_id
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": "Bearer " + read_token(self._token_file),
        }
        if session_id:
            headers["MCP-Session-Id"] = session_id
        if protocol:
            headers["MCP-Protocol-Version"] = protocol
        kind = http.client.HTTPSConnection if self._url.scheme == "https" else http.client.HTTPConnection
        conn = kind(self._host, self._url.port, timeout=2)
        try:
            try:
                conn.connect()
            except (OSError, http.client.HTTPException):
                raise MCPError("mcp_response_unavailable", not_applied=True) from None
            sock = conn.sock
            if sock is None:
                raise MCPError("mcp_response_unavailable")
            sock.settimeout(timeout)

            def interrupt():
                with suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)

            with cancel.interrupt_with(interrupt) if cancel is not None else nullcontext():
                conn.request("POST", self._url.path, json.dumps(message), headers)
                with closing(conn.getresponse()) as response:
                    if response.status == 404 and session_id:
                        raise SessionExpired()
                    if response.status in {401, 403}:
                        raise MCPError("mcp_forbidden", not_applied=True)
                    if response.status in {429, 503}:
                        raise MCPError("mcp_unavailable", retry_floor(response.getheader("Retry-After")))
                    if "id" not in message:
                        if response.status != 202:
                            raise MCPError("mcp_invalid_response")
                        yield iter(())
                    else:
                        if response.status != 200:
                            raise MCPError("mcp_unavailable")
                        if message["method"] == "initialize":
                            session_id = response.getheader("MCP-Session-Id")
                            if session_id and not re.fullmatch(r"[!-~]{1,1024}", session_id):
                                raise MCPError("mcp_invalid_response")
                            session.session_id = session_id
                        yield self._messages(response)
        except (OSError, http.client.HTTPException, ValueError):
            raise MCPError("mcp_response_unavailable") from None
        finally:
            conn.close()

    @staticmethod
    def _decode(data):
        try:
            return json.loads(data)
        except (UnicodeError, ValueError):
            raise MCPError("mcp_invalid_response") from None

    @classmethod
    def _messages(cls, response):
        media = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
        limit = 1 << 20
        if media == "application/json":
            data = response.read(limit + 1)
            if len(data) > limit:
                raise MCPError("mcp_invalid_response")
            yield cls._decode(data)
        elif media == "text/event-stream":
            data = []
            while limit > 0:
                line = response.readline(limit + 1)
                if not line:
                    return
                limit -= len(line)
                if limit < 0:
                    break
                if line in (b"\n", b"\r\n") and data:
                    yield cls._decode(b"\n".join(data))
                    data.clear()
                elif line.startswith(b"data:"):
                    data.append(line[5:].rstrip(b"\r\n").removeprefix(b" "))
            raise MCPError("mcp_invalid_response")
        else:
            raise MCPError("mcp_invalid_response")
