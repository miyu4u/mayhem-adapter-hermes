"""Model-visible topic operations. Core validates values and resource permissions."""

from .schema import argument_shapes

FIELDS = {
    "topics.subscribe": ({"topic"}, {"mode", "start"}),
    "topics.publish": ({"topic", "payload_type", "payload"}, {"ttl_ms", "idempotency_key"}),
    "topics.read": ({"subscription_id"}, {"cursor", "limit", "include_acked", "wait_ms"}),
    "topics.ack": ({"subscription_id", "delivery_id", "stage"}, set()),
    "topics.unsubscribe": ({"subscription_id"}, set()),
}

_STRING = {"type": "string", "minLength": 1}
TOOL = {
    "name": "mayhem_topics",
    "description": "Subscribe to a topic, publish a message, read or acknowledge your deliveries, or unsubscribe.",
    "parameters": {
        "type": "object", "additionalProperties": False, "required": ["action", "args"],
        "properties": {
            "action": {"type": "string", "enum": list(FIELDS)},
            "args": argument_shapes(
                FIELDS,
                {
                    **{key: _STRING for key in ("topic", "payload_type", "idempotency_key",
                                                "subscription_id", "cursor", "delivery_id")},
                    "mode": {"type": "string", "enum": ["durable", "ephemeral"]},
                    "start": {"type": "string", "enum": ["latest"]},
                    "payload": {"description": "The message payload, matching payload_type."},
                    "ttl_ms": {"type": "integer", "minimum": 1},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200},
                    "include_acked": {"type": "boolean"},
                    "wait_ms": {"type": "integer", "minimum": 0, "maximum": 30000},
                    "stage": {"type": "string", "enum": ["delivered"]},
                },
                "subscribe: topic; publish: topic, payload_type, payload; "
                "read/unsubscribe: subscription_id; ack: subscription_id, delivery_id, stage.",
            ),
        },
    },
}
