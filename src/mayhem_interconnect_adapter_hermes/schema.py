"""Strict-provider-compatible schemas for standalone argument key sets."""

from itertools import combinations


def argument_shapes(fields, properties, description):
    # Strict normalization makes every advertised object property required. Enumerate
    # complete legal key sets instead of advertising unrelated optional properties.
    shapes = set()
    for required, optional in fields.values():
        optional = sorted(optional)
        for size in range(len(optional) + 1):
            for subset in combinations(optional, size):
                shapes.add(tuple(sorted((*required, *subset))))
    return {
        "description": description,
        "anyOf": [
            {"type": "object", "properties": {key: properties[key] for key in keys},
             "required": list(keys), "additionalProperties": False}
            for keys in sorted(shapes)
        ],
    }
