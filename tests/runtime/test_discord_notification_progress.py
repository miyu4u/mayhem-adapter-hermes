"""IMP-HER-039: a process dies after Discord accepts a post but before its response."""

import asyncio
import importlib
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock


async def receive(home, phase):
    discord = importlib.import_module("discord")
    from mayhem_interconnect_adapter_hermes.main import create_discord_surface, create_gateway
    from mayhem_interconnect_adapter_hermes.binding import Binding
    from mayhem_interconnect_adapter_hermes.gateway.delivery import Delivery
    from mayhem_interconnect_adapter_hermes.receiver import _Lane
    from mayhem_interconnect_adapter_hermes.surface.discord.turns import DiscordSession

    settings = {"hermes_profile": "progress", "guild_id": "123456789012345678", "parent_id": "223456789012345678",
                "thread_id": "323456789012345678", "user_id": "423456789012345678"}
    gateway = create_gateway(home, {"workspace": "progress"}, "", None, session_cwd=lambda _: None)
    surface = create_discord_surface(gateway, settings)
    binding = Binding("logical", 1, {"workspace": "progress"})
    channel = Mock(spec=discord.Thread)
    channel.id, channel.parent_id = map(int, (settings["thread_id"], settings["parent_id"]))
    channel.guild = SimpleNamespace(id=int(settings["guild_id"]))
    channel.archived = channel.locked = False
    author = SimpleNamespace(id=1)
    bot = SimpleNamespace(fetch_channel=AsyncMock(return_value=channel), is_ready=lambda: True, user=author)
    surface.connection = (bot, asyncio.get_running_loop())
    surface.turns.session = DiscordSession("native", "key")
    handle = gateway.registry.open("discord", "key", "native", binding=("logical", 1),
                                   owner=surface.connection, deliver=surface.post_thread)
    lane = _Lane("native", "key", binding, route=handle)
    delivery = Delivery(gateway.service, gateway.host_state, gateway.registry, discord=gateway.discord_store)
    surface.active = (lane.native, lane.key, surface.connection)

    async def send(content, **kwargs):
        # Independent durable stand-in for Discord's committed message list.
        with sqlite3.connect(home / "remote.sqlite") as remote:
            remote.execute("INSERT INTO posts(nonce,content) VALUES(?,?)", (kwargs["nonce"], content))
        if phase == "interrupt":
            os._exit(39)
        message = SimpleNamespace(id=523456789012345678, channel=channel, author=author, content=content)
        channel.fetch_message = AsyncMock(return_value=message)
        return message

    channel.send = send

    def poll():
        delivery.attach(lane)
        items = [{"delivery_id": "original", "payload": "original"}]
        if phase == "restart":
            items.append({"delivery_id": "control", "payload": "control"})
        delivery.auto(lane, items)

    await asyncio.to_thread(poll)


class DiscordNotificationProgress(unittest.TestCase):
    def test_response_loss_then_process_restart(self):
        python = os.environ.get("MAYHEM_TEST_HERMES_PYTHON")
        if not python:
            self.skipTest("set MAYHEM_TEST_HERMES_PYTHON to the installed Hermes interpreter")
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            with sqlite3.connect(home / "remote.sqlite") as remote:
                remote.execute("CREATE TABLE posts(nonce TEXT, content TEXT)")
            for phase, expected in (("interrupt", 39), ("restart", 0)):
                run = subprocess.run([python, "-IB", Path(__file__).resolve(), phase, home], cwd=home,
                                     env={"HOME": tmp, "HERMES_HOME": tmp, "PATH": os.defpath},
                                     capture_output=True, text=True, timeout=25)
                self.assertEqual(run.returncode, expected, run.stderr)
                journal, = (home / "mayhem/discord").glob("*.sqlite")
                with sqlite3.connect(journal) as db, sqlite3.connect(home / "remote.sqlite") as remote:
                    posts = remote.execute("SELECT nonce,content FROM posts ORDER BY rowid").fetchall()
                    rows = db.execute("SELECT delivery,message_id,verified FROM post ORDER BY rowid").fetchall()
                self.assertEqual(rows[0], ("original", None, 0))
                self.assertTrue(posts[0][1].endswith("Peer message:\noriginal"))
                if phase == "interrupt":
                    self.assertEqual((len(posts), len(rows)), (1, 1))
                else:
                    self.assertEqual((len(posts), len(rows)), (2, 2))
                    self.assertNotEqual(posts[0][0], posts[1][0])
                    self.assertTrue(posts[1][1].endswith("Peer message:\ncontrol"))
                    self.assertEqual(rows[1], ("control", "523456789012345678", 1))


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
    asyncio.run(receive(Path(sys.argv[2]), sys.argv[1]))
