"""Exercise the lifetime of verified Discord input across the Hermes turn hooks."""

from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from mayhem_interconnect_adapter_hermes.surface.discord import turns


class DiscordAdmissionTests(unittest.TestCase):
    def setUp(self):
        try:
            import discord
        except ModuleNotFoundError as exc:
            if exc.name != "discord":
                raise
            self.skipTest("requires discord.py")

        guild, parent, thread, user = (10**18 + n for n in range(4))
        self.channel = Mock(spec=discord.Thread, guild=SimpleNamespace(id=guild), parent_id=parent, id=thread)
        self.user = SimpleNamespace(id=user, bot=False)
        self.message_type = discord.Message
        self.first_id = 2 * 10**18
        self.source = {
            "chat_type": "thread", "scope_id": str(guild), "parent_chat_id": str(parent),
            "chat_id": str(thread), "thread_id": str(thread), "user_id": str(user),
        }
        self.env = {
            "PLATFORM": "discord", "CHAT_TYPE": "thread", "SCOPE_ID": str(guild),
            "PARENT_CHAT_ID": str(parent), "CHAT_ID": str(thread), "THREAD_ID": str(thread),
            "ACTOR_ID": str(user), "ID": "native", "KEY": "key", "MESSAGE_ID": str(self.first_id),
        }
        settings = {"guild_id": str(guild), "parent_id": str(parent), "thread_id": str(thread), "user_id": str(user)}
        self.turns = turns.DiscordTurns(settings, owns_guild=lambda guild: guild is self.channel.guild, rotated=lambda: None)
        self.now = 1000
        self.enterContext(patch.object(turns, "session_env", self.env.get))
        self.enterContext(patch.object(turns, "monotonic", lambda: self.now, create=True))

    def observe(self, message_id):
        message = Mock(spec=self.message_type, id=message_id, channel=self.channel, author=self.user, webhook_id=None)
        self.turns.observe(SimpleNamespace(raw_message=message, message_id=str(message_id), internal=False))

    def admit(self, message_id):
        self.turns.admit("key", "discord", self.source, str(message_id))

    def assert_first_message_starts_one_turn(self):
        self.turns.begin("native", "turn")
        self.assertTrue(self.turns.permits("native", "turn"), "the oldest verified message did not authorize its turn")
        self.turns.end("native", "turn")
        self.turns.begin("native", "replayed-turn")
        self.assertFalse(self.turns.permits("native", "replayed-turn"))

    def test_verified_ingress_can_be_admitted_after_300_seconds(self):
        self.observe(self.first_id)
        self.now += 301
        self.admit(self.first_id)
        self.assert_first_message_starts_one_turn()

    def test_admitted_message_can_start_after_300_seconds(self):
        self.observe(self.first_id)
        self.admit(self.first_id)
        self.now += 301
        self.assert_first_message_starts_one_turn()

    def test_verified_ingress_is_retained_with_65_messages_waiting(self):
        for message_id in range(self.first_id, self.first_id + 65):
            self.observe(message_id)
        self.admit(self.first_id)
        self.assert_first_message_starts_one_turn()

    def test_admission_is_retained_with_65_messages_waiting(self):
        for message_id in range(self.first_id, self.first_id + 65):
            self.observe(message_id)
            self.admit(message_id)
        self.assert_first_message_starts_one_turn()

    def test_wrong_source_and_session_do_not_consume_matching_input(self):
        self.observe(self.first_id)
        self.turns.admit("key", "discord", {**self.source, "user_id": "99"}, str(self.first_id))
        self.turns.begin("native", "wrong-source")
        self.assertFalse(self.turns.permits("native", "wrong-source"))
        self.admit(self.first_id)
        self.env["KEY"] = "other"
        self.turns.begin("native", "wrong-key")
        self.assertFalse(self.turns.permits("native", "wrong-key"))
        self.env["KEY"] = "key"
        self.assert_first_message_starts_one_turn()
        self.admit(self.first_id)
        self.turns.begin("native", "replayed-admission")
        self.assertFalse(self.turns.permits("native", "replayed-admission"))

    def test_retiring_the_route_clears_ingress_and_admission(self):
        self.observe(self.first_id)
        self.admit(self.first_id)
        self.observe(self.first_id + 1)
        self.turns.retire()

        self.turns.begin("native", "stale-admission")
        self.assertFalse(self.turns.permits("native", "stale-admission"))
        self.env["MESSAGE_ID"] = str(self.first_id + 1)
        self.admit(self.first_id + 1)
        self.turns.begin("native", "stale-ingress")
        self.assertFalse(self.turns.permits("native", "stale-ingress"))
