"""Presentation of Mayhem peer messages and reply routes on Hermes surfaces."""

import json
import os
import unicodedata
from typing import TypeGuard


def normalized_cwd(cwd):
    if not nonblank(cwd):
        return None
    if os.path.isabs(cwd):
        try:
            return os.path.realpath(cwd, strict=True)
        except (OSError, ValueError):
            pass  # Keep the spelling of an inaccessible directory.
    return cwd


def _text(value):
    return "".join(
        "＠" if char == "@" else f"\\u{ord(char):04x}"
        if char != "\n" and unicodedata.category(char) in {"Cc", "Cf", "Cs"}
        else char for char in value
    )


def _payload(value):
    if isinstance(value, str):
        return _text(value)
    if isinstance(value, list):
        return [_payload(item) for item in value]
    if isinstance(value, dict):
        return {_text(key): _payload(item) for key, item in value.items()}
    return value


def _request(payload: object) -> TypeGuard[dict]:
    return (isinstance(payload, dict) and payload.get("kind") == "rpc.request"
            and payload.get("operation") == "conversation.ask"
            and isinstance(payload.get("payload"), str)
            and isinstance(payload.get("request_id"), str) and bool(payload["request_id"].strip()))


def _identifier(value):
    return json.dumps(value, ensure_ascii=True).replace("@", "\\u0040")


def manual_page(page):
    if not isinstance(page, dict) or not isinstance(page.get("items"), list) or not page["items"]:
        return page
    items = []
    for item in page["items"]:
        if isinstance(item, dict):
            item = {key: value for key, value in item.items() if key not in {"reply_example", "delivery_note"}}
            if "payload" in item:
                payload = item["payload"]
                rendered = _payload(payload)
                if isinstance(rendered, dict) and _request(payload):
                    rendered["request_id"] = payload["request_id"]
                item["payload"] = rendered
        items.append(item)
    return {**page, "items": items}


def block(item):
    if (not isinstance(item, dict) or not isinstance(item.get("delivery_id"), str)
            or not item["delivery_id"].strip()):
        return None
    delivery = _identifier(item["delivery_id"])
    payload = item.get("payload")
    if isinstance(payload, str):
        return (f"Mayhem message (delivery_id={delivery}):\n"
                f"Peer message:\n{_text(payload)}")
    if _request(payload):
        request = _identifier(payload["request_id"])
        return (f"Mayhem conversation.ask (delivery_id={delivery}, request_id={request}):\n"
                f"Peer question:\n{_text(payload['payload'])}")
    return None


def nonblank(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip())


def display_value(value):
    return json.dumps(_text(value), ensure_ascii=False)


def send_ids(payload):
    if not isinstance(payload, dict) or "error" in payload:
        return None
    message, delivery = payload.get("message_id"), payload.get("delivery_id")
    return (message, delivery) if nonblank(message) and nonblank(delivery) else None
