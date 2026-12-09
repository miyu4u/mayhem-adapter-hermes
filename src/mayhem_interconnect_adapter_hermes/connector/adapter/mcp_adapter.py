"""Map Mayhem operations to MCP tools and interpret their receipts."""

from threading import Lock

from ...display import nonblank
from ..mcp.client import MCPClient
from ..mcp.transports.interface import Cancellation, MCPError
from .interface import ActionNotApplied, CallError, InboxItemTooLarge


def _call_error(error):
    kind = ActionNotApplied if error.not_applied else CallError
    return kind(error.code, error.retry_after)


class MCPInboxWait:
    def __init__(self, run):
        self._run = run
        self._cancel = Cancellation()

    def run(self) -> dict:
        try:
            self._cancel.check()
            try:
                return self._run(self._cancel)
            finally:
                self._cancel.check()
        except MCPError as error:
            raise _call_error(error) from None

    def cancel(self):
        self._cancel.cancel()


class MCPAdapter:
    def __init__(self, client: MCPClient):
        self._client = client
        self._wait_limit = None
        self._wait_lock = Lock()

    def _call(self, tool, action, args, context, **exchange):
        try:
            result = self._client.call_tool(tool, {"action": action, "args": args, "context": context}, **exchange)
        except MCPError as error:
            raise _call_error(error) from None
        return self._data(result, registration=tool == "mayhem_ops" and action == "sessions.register")

    @staticmethod
    def _data(result, *, registration=False):
        data = result.get("structuredContent")
        if not isinstance(data, dict):
            raise CallError("mcp_invalid_response")
        if result.get("isError") is True:
            code = data.get("code")
            if code == "inbox_item_too_large":
                delivery, message, cursor = (data.get(key) for key in ("delivery_id", "message_id", "resume_cursor"))
                if not (nonblank(delivery) and nonblank(message) and nonblank(cursor)):
                    raise CallError("mcp_invalid_response")
                raise InboxItemTooLarge(delivery, message, cursor)
            if code in (
                "forbidden", "stale_incarnation", "invalid_input", "idempotency_conflict",
                "cursor_expired", "not_found", "inactive_session", "inbox_payload_too_large",
            ) or (registration and isinstance(code, str) and code in {"unauthorized", "resume_unavailable", "conflict"}):
                raise ActionNotApplied(code)
            raise CallError("uncertain" if code == "uncertain" else "mcp_action_rejected")
        return data

    def send(self, context, recipient, text, key):
        return self._call("mayhem", "send", {"recipient_session_id": recipient, "text": text},
                          {**context, "idempotency_key": key})

    def ask(self, context, recipient, text, key):
        return self._call("mayhem", "ask", {"recipient_session_id": recipient, "text": text},
                          {**context, "idempotency_key": key})

    def lookup_ask(self, context, recipient, text, key):
        return self._call("mayhem_ops", "rpc.lookup", {
            "target_session_id": recipient, "operation": "conversation.ask", "payload": text,
        }, {**context, "idempotency_key": key})

    def reply(self, context, request_id, text):
        return self._call("mayhem", "reply", {"request_id": request_id, "text": text}, context)

    def status(self, context, request_id):
        return self._call("mayhem", "status", {"request_id": request_id}, context)

    def message_status(self, context, message_id):
        return self._call("mayhem_ops", "messages.status", {"message_id": message_id}, context)

    def list_sessions(self, context, filters, cursor=None):
        args = {**filters, "cursor": cursor} if cursor is not None else filters
        return self._call("mayhem", "list", args, context)

    def list_by_cwd(self, context, cwd=None, cursor=None):
        args = {key: value for key, value in (("cwd", cwd), ("cursor", cursor)) if value is not None}
        return self._call("mayhem", "list-cwd", args, context)

    def list_by_machine(self, context, machine_name=None, cursor=None):
        args = {key: value for key, value in (("machine_name", machine_name), ("cursor", cursor)) if value is not None}
        return self._call("mayhem", "list-machine", args, context)

    def read_inbox(self, context, cursor=None):
        return self._call("mayhem", "inbox", {"cursor": cursor} if cursor is not None else {}, context)

    def prepare_inbox_wait(self, context, wait_ms):
        return MCPInboxWait(lambda cancel: self._read_first_page(context, wait_ms, cancel))

    def _read_first_page(self, context, wait_ms, cancel):
        with self._wait_lock:
            limit = self._wait_limit
        if limit is None:
            limit = self._catalog_wait_limit(cancel)
            with self._wait_lock:
                if self._wait_limit is None:
                    self._wait_limit = limit
                limit = self._wait_limit
        if limit:
            wait = min(wait_ms, limit)
            try:
                return self._call("mayhem", "inbox", {"wait_ms": wait}, context,
                                  timeout=2 + wait / 1000, cancel=cancel)
            except ActionNotApplied as error:
                cancel.check()
                if error.code != "invalid_input":
                    raise
                with self._wait_lock:
                    self._wait_limit = 0
        return self._call("mayhem", "inbox", {}, context, cancel=cancel)

    def _catalog_wait_limit(self, cancel):
        try:
            catalog = self._client.list_tools(cancel=cancel)
        except MCPError as error:
            if error.code == "mcp_forbidden":
                return 0
            raise
        for tool in catalog.get("tools", []):
            if tool.get("name") != "mayhem":
                continue
            for branch in tool.get("inputSchema", {}).get("oneOf", []):
                props = branch.get("properties", {})
                if props.get("action", {}).get("const") == "inbox":
                    wait = props.get("args", {}).get("properties", {}).get("wait_ms", {})
                    limit = wait.get("maximum")
                    if wait.get("type") == "integer" and type(limit) is int:
                        return max(0, min(limit, 30000))
        return 0

    def ack_delivery(self, context, delivery_id, stage, evidence):
        return self._call("mayhem_ops", "messages.ack", {
            "delivery_id": delivery_id, "stage": stage, "evidence": evidence,
        }, context)

    def register_session(self, scope, request):
        return self._call("mayhem_ops", "sessions.register", request, {"scope": scope})

    def heartbeat(self, context):
        return self._call("mayhem_ops", "sessions.heartbeat", {}, context)

    def close_session(self, context):
        return self._call("mayhem_ops", "sessions.close", {}, context)

    def update_introduction(self, context, introduction):
        return self._call("mayhem_ops", "sessions.update_introduction", {"introduction": introduction}, context)

    def subscribe_topic(self, context, topic, options):
        return self._call("mayhem_ops", "topics.subscribe", {**options, "topic": topic}, context)

    def publish_topic(self, context, topic, payload, options):
        return self._call("mayhem_ops", "topics.publish", {**options, "topic": topic, "payload": payload}, context)

    def read_topic(self, context, subscription_id, options):
        return self._call("mayhem_ops", "topics.read", {**options, "subscription_id": subscription_id}, context)

    def ack_topic(self, context, subscription_id, delivery_id, evidence):
        return self._call("mayhem_ops", "topics.ack", {
            "subscription_id": subscription_id, "delivery_id": delivery_id, "stage": "delivered", "evidence": evidence,
        }, context)

    def unsubscribe_topic(self, context, subscription_id):
        return self._call("mayhem_ops", "topics.unsubscribe", {"subscription_id": subscription_id}, context)
