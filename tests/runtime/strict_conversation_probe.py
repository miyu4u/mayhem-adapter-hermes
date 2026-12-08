"""Check captured Hermes tools after strict normalization by the installed OpenAI SDK."""

import json
import sys
from importlib import import_module
from itertools import combinations


def main():
    # These dependencies come from the installed Hermes interpreter used by this probe.
    validator_type = import_module("jsonschema").Draft202012Validator
    normalize = import_module("openai.lib._pydantic")._ensure_strict_json_schema
    schemas = json.load(sys.stdin)
    validators = {}
    for name, raw in schemas.items():
        normalized = normalize(raw, path=(), root=raw)
        validator_type.check_schema(normalized)
        validators[name] = validator_type(normalized)
    validator = validators["mayhem"]
    for action, args in (
        ("list-cwd", {}), ("list-cwd", {"cwd": "/work"}), ("list-cwd", {"cursor": "page"}),
        ("list-cwd", {"cwd": "/work", "cursor": "page"}), ("inbox", {}),
        ("list", {"cwd": "/work", "machine_name": "host", "cursor": "page"}),
        ("list-machine", {"machine_name": "host"}),
        ("ask", {"recipient_session_id": "peer", "text": "question"}),
        ("send", {"recipient_session_id": "peer", "text": "notice"}),
        ("reply", {"request_id": "request", "text": "answer"}), ("status", {"request_id": "request"}),
    ):
        validator.validate({"action": action, "args": args})
    for args in ({"text": "missing recipient"}, {"request_id": ""}, {"cursor": None},
                 {"request_id": "request", "recipient_session_id": "peer"}, {"unknown": "value"}):
        if validator.is_valid({"action": "list-cwd", "args": args}):
            raise AssertionError(f"unexpected argument shape: {args}")

    ops = validators["mayhem_ops"]
    for action, args in (("messages.status", {"message_id": "sent"}),
                         ("sessions.update_introduction", {"introduction": "hello"})):
        ops.validate({"action": action, "args": args})
    for args in ({}, {"message_id": "sent", "introduction": "hello"},
                 {"message_id": "sent", "unknown": "x"}, {"message_id": ""}):
        if ops.is_valid({"action": "messages.status", "args": args}):
            raise AssertionError(f"unexpected ops shape: {args}")

    topics = validators["mayhem_topics"]
    cases = (
        ("topics.subscribe", {"topic": "t"}, {"mode": "durable", "start": "latest"}),
        ("topics.publish", {"topic": "t", "payload_type": "json", "payload": {"arbitrary": [0, False]}},
         {"ttl_ms": 1, "idempotency_key": "key"}),
        ("topics.read", {"subscription_id": "sub"},
         {"cursor": "next", "limit": 1, "include_acked": False, "wait_ms": 0}),
        ("topics.ack", {"subscription_id": "sub", "delivery_id": "d", "stage": "delivered"}, {}),
        ("topics.unsubscribe", {"subscription_id": "sub"}, {}),
    )
    for action, required, optional in cases:
        for count in range(len(optional) + 1):
            for keys in combinations(optional, count):
                args = required | {key: optional[key] for key in keys}
                topics.validate({"action": action, "args": args})
                if topics.is_valid({"action": action, "args": args | {"unrelated": "x"}}):
                    raise AssertionError(f"unexpected topic shape: {args}")
    for payload in (None, False, 0, "text", [1, {"nested": True}], {"free": {"nested": 1}}):
        topics.validate({"action": "topics.publish", "args": {
            "topic": "t", "payload_type": "json", "payload": payload,
        }})
    for args in ({}, {"topic": "t", "payload_type": "json"},
                 {"subscription_id": "sub", "delivery_id": "d", "stage": "processed"},
                 {"subscription_id": "sub", "delivery_id": "d", "stage": "delivered", "wait_ms": 0}):
        if topics.is_valid({"action": "topics.ack", "args": args}):
            raise AssertionError(f"unexpected topic shape: {args}")


if __name__ == "__main__":
    main()
