"""Mayhem operations shared by native host surfaces."""

import json

from ..connector.adapter.interface import ActionNotApplied, CallError

_UNCERTAIN = {"mcp_invalid_response", "mcp_response_unavailable", "mcp_session_expired",
              "mcp_unavailable", "uncertain"}


class MayhemService:
    def __init__(self, client, bindings, introduction, journal):
        self._client = client
        self.bindings = bindings
        self._introduction = introduction
        self._journal = journal

    @property
    def configured(self):
        return self._client is not None

    def bind(self, native, capabilities=(), *, expected=None):
        if expected is None:
            return self.bindings.get_or_register(native, self._introduction, self._client.register_session, capabilities)
        return self.bindings.get_or_register(native, self._introduction, self._client.register_session,
                                             capabilities, expected=expected)

    def current_binding(self, native):
        return self.bindings.current(native)

    def close(self, native):
        return self.bindings.close(native, self._client.close_session)

    def invalidate(self, native, expected=None):
        if expected is None:
            return self.bindings.invalidate(native)
        return self.bindings.invalidate(native, expected=expected)

    def submit_outbound(self, context, call_id, action, args):
        key, first, retry_refused, receipt = self._journal.begin(context, call_id, action, args)
        try:
            return self._resolve(context, key, action, args, first, receipt)
        except CallError as error:
            if action == "send":
                settled = (first or retry_refused) and isinstance(error, ActionNotApplied)
            else:
                settled = error.code in {"invalid_input", "forbidden", "idempotency_conflict", "not_found",
                                         "inbox_payload_too_large"}
            if settled:
                self._journal.settle(context, key)
            raise

    def recover_outbound(self, context, *, current=None):
        for key, action, target, body in self._journal.pending(context):
            if current is not None and not current():
                return
            try:
                self._resolve(context, key, action, {"recipient_session_id": target, "text": body}, False, None)
            except CallError as error:
                if error.code == "stale_incarnation":
                    raise

    def request_ids(self, context):
        return self._journal.request_ids(context)

    def _resolve(self, context, key, action, args, first, receipt):
        if receipt:
            return json.loads(receipt)
        result = None
        if first or action == "send":
            try:
                operation = self._client.ask if action == "ask" else self._client.send
                result = operation(context, args["recipient_session_id"], args["text"], key)
                fields = ("request_id",) if action == "ask" else ("message_id", "delivery_id")
                if not all(isinstance(result.get(k), str) and result[k] for k in fields):
                    raise CallError("mcp_invalid_response")
            except CallError as error:
                if action != "ask" or error.code not in _UNCERTAIN:
                    raise
                result = None
        if result is None:
            lookup = self._client.lookup_ask(context, args["recipient_session_id"], args["text"], key)
            if lookup.get("outcome") == "ambiguous":
                raise CallError("uncertain")
            result = lookup.get("record")
            if (lookup.get("outcome") != "found" or not isinstance(result, dict)
                    or not isinstance(result.get("request_id"), str) or not result["request_id"]):
                raise CallError("mcp_invalid_response")
        self._journal.settle(context, key, result)
        return result

    def conversation(self, action, args, context):
        if action == "list":
            return self._client.list_sessions(context, {k: v for k, v in args.items() if k != "cursor"},
                                              args.get("cursor"))
        if action == "list-cwd":
            return self._client.list_by_cwd(context, args.get("cwd"), args.get("cursor"))
        if action == "list-machine":
            return self._client.list_by_machine(context, args.get("machine_name"), args.get("cursor"))
        if action == "inbox":
            return self._client.read_inbox(context, args.get("cursor"))
        if action == "reply":
            return self._client.reply(context, args["request_id"], args["text"])
        if action == "status":
            return self._client.status(context, args["request_id"])
        raise ValueError("unsupported conversation action")

    def operation(self, action, args, context):
        if action == "messages.status":
            return self._client.message_status(context, args["message_id"])
        if action == "sessions.update_introduction":
            return self._client.update_introduction(context, args["introduction"])
        if action == "topics.subscribe":
            return self._client.subscribe_topic(context, args["topic"],
                                                {k: v for k, v in args.items() if k != "topic"})
        if action == "topics.publish":
            return self._client.publish_topic(context, args["topic"], args["payload"],
                                              {k: v for k, v in args.items() if k not in {"topic", "payload"}})
        if action == "topics.read":
            return self._client.read_topic(context, args["subscription_id"],
                                           {k: v for k, v in args.items() if k != "subscription_id"})
        if action == "topics.ack":
            return self._client.ack_topic(context, args["subscription_id"], args["delivery_id"], args["evidence"])
        if action == "topics.unsubscribe":
            return self._client.unsubscribe_topic(context, args["subscription_id"])
        raise ValueError("unsupported operation")

    def heartbeat(self, context):
        return self._client.heartbeat(context)

    def ack_delivery(self, context, delivery_id, stage, evidence):
        return self._client.ack_delivery(context, delivery_id, stage, evidence)

    def read_inbox(self, context, cursor=None):
        return self._client.read_inbox(context, cursor)

    def prepare_inbox_wait(self, context, wait_ms):
        return self._client.prepare_inbox_wait(context, wait_ms)

    def status(self, context, request_id):
        return self._client.status(context, request_id)
