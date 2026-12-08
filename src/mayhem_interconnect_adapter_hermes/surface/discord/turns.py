"""Bind Discord commands and tools to a session observed through Hermes hooks."""

from dataclasses import dataclass
from threading import Lock

from ...display import nonblank
from .contracts import snowflake


def session_env(field):
    from gateway.session_context import get_session_env

    return get_session_env(f"HERMES_SESSION_{field}")


@dataclass(frozen=True)
class DiscordSession:
    native: str
    key: str


class DiscordTurns:
    def __init__(self, settings, *, owns_guild, rotated):
        self.settings = settings
        self.owns_guild = owns_guild
        self.rotated = rotated
        self.lock = Lock()
        self.ingress = set()
        self.admissions = set()
        self.session = self.turn = None

    def _route(self):
        cfg = self.settings
        return (cfg["guild_id"], cfg["parent_id"], cfg["thread_id"], cfg["user_id"])

    def observe(self, event, **_kwargs):
        import discord

        raw = event.raw_message
        if (event.internal or not isinstance(raw, discord.Message) or not isinstance(raw.channel, discord.Thread)
                or raw.author.bot or raw.webhook_id is not None or str(raw.id) != event.message_id
                or (str(raw.channel.guild.id), str(raw.channel.parent_id), str(raw.channel.id),
                    str(raw.author.id)) != self._route() or not self.owns_guild(raw.channel.guild)):
            return
        with self.lock:
            self.ingress.add(event.message_id)

    def admit(self, session_key, platform, source, message_id, **_kwargs):
        if (platform != "discord" or not nonblank(session_key) or not snowflake(message_id)
                or source.get("chat_type") != "thread" or source.get("chat_id") != source.get("thread_id")
                or tuple(source.get(k) for k in ("scope_id", "parent_chat_id", "thread_id", "user_id")) != self._route()):
            return
        with self.lock:
            if message_id in self.ingress:
                self.ingress.remove(message_id)
                self.admissions.add((session_key, message_id))

    def _matches_route(self):
        return (session_env("PLATFORM") == "discord" and session_env("CHAT_TYPE") == "thread"
                and session_env("CHAT_ID") == session_env("THREAD_ID")
                and tuple(map(session_env, ("SCOPE_ID", "PARENT_CHAT_ID", "THREAD_ID", "ACTOR_ID"))) == self._route())

    def begin(self, session_id, turn_id, **_kwargs):
        if not (nonblank(turn_id) and nonblank(session_id) and session_env("ID") == session_id
                and self._matches_route()):
            return
        key, message = session_env("KEY"), session_env("MESSAGE_ID")
        with self.lock:
            if (key, message) not in self.admissions:
                return
            self.admissions.remove((key, message))
            previous = self.session
            if previous is None or (previous.native, previous.key) != (session_id, key):
                self.session = DiscordSession(session_id, key)
            self.turn = (turn_id, message)
            rotated = previous is not None and self.session is not previous
        if rotated:
            self.rotated()

    def permits(self, native, turn_id):
        if session_env("ID") != native or not self._matches_route():
            return False
        with self.lock:
            return (self.session is not None and self.session.native == native
                    and self.session.key == session_env("KEY")
                    and self.turn == (turn_id, session_env("MESSAGE_ID")))

    def end(self, session_id=None, turn_id=None, **_kwargs):
        with self.lock:
            if (self.session is not None and self.session.native == session_id and self.turn is not None
                    and (not turn_id or turn_id == self.turn[0])):
                self.turn = None

    def current(self):
        with self.lock:
            return self.session

    def retire(self, session_id=None):
        with self.lock:
            if session_id is not None and (self.session is None or self.session.native != session_id):
                return False
            self.ingress.clear()
            self.admissions.clear()
            self.session = self.turn = None
            return True
