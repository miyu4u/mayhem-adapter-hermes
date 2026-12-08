"""Native Discord route references shared across the submit boundary."""

import re
from collections.abc import Callable
from dataclasses import dataclass, field

ROUTE_IDS = ("guild_id", "parent_id", "thread_id", "user_id")

def snowflake(value):
    return isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,19}", value) is not None and int(value) < 2**64


@dataclass(frozen=True)
class DiscordBinding:
    session_id: str
    incarnation: int


@dataclass(frozen=True)
class DiscordCommandReference:
    key: str
    binding: DiscordBinding | None
    current: Callable[[], bool] = field(repr=False)
    owner: object = field(repr=False)
    deliver: Callable | None = field(default=None, repr=False)


@dataclass(frozen=True)
class DiscordChatReference:
    admit: Callable[[], bool] = field(repr=False)
    current: Callable[[], bool] = field(repr=False)
    listening: Callable[[], bool] = field(repr=False)
