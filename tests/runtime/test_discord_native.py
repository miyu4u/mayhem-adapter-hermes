"""Native plugin discovery, Discord/Gateway admission & SDK payloads without an external connection."""

import asyncio
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch


PROFILE = os.environ.get("MAYHEM_FIXTURE_PROFILE", "route-fixture")
GUILD, PARENT, THREAD, USER = "1200000000000000001", "2300000000000000002", "3400000000000000003", "4500000000000000004"
SOURCE = Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes"


async def exercise():
    import discord
    from discord.ext.commands import Bot
    from gateway.config import GatewayConfig, Platform, PlatformConfig
    from gateway.run import GatewayRunner
    from gateway.session import SessionStore
    from hermes_cli.plugins import get_plugin_command_handler, get_plugin_manager
    from hermes_constants import get_hermes_home
    from plugins.platforms.discord.adapter import DiscordAdapter
    from tests.fakes.platforms.discord_standin import APP_ID, DiscordStandin
    from discord.webhook.async_ import async_context

    home = get_hermes_home()
    manager = get_plugin_manager()
    manager.discover_and_load()
    # Wire the factory once, as the host does when the transport connects.
    server = DiscordStandin()
    server.add_text_channel(PARENT, "parent")
    bot = Bot(command_prefix="!", application_id=int(APP_ID), intents=discord.Intents.none(),
              allowed_mentions=discord.AllowedMentions.all())
    await bot._async_setup_hook()
    state = bot._connection
    state.user = discord.ClientUser(state=state, data=server._bot_user())
    guild_payload = server._guild_payload()
    guild_payload["roles"].append({**guild_payload["roles"][0], "id": "123456", "name": "allowed-role"})
    guild = discord.Guild(data=guild_payload, state=state)
    state._add_guild(guild)
    channel = discord.Thread(guild=guild, state=state, data=server._make_thread(PARENT, THREAD, {"name": "target"}))
    guild._add_thread(channel)
    bot._ready.set()
    writes, reads, requests, acks, replies = [], [], [], [], []
    arrived = asyncio.Event()
    blocked, release = Event(), Event()

    async def send(channel_id, *, params):
        assert channel_id == int(THREAD)
        payload = params.payload
        assert payload["allowed_mentions"] == {"parse": []}, payload
        assert "message_reference" not in payload and payload["enforce_nonce"] is True
        assert "@" not in payload["content"] and "<#" not in payload["content"]
        writes.append(payload["content"])
        return server._r_create_message({**payload, "channel_id": str(channel_id)})[1]

    async def fetch(channel_id, message_id):
        assert channel_id == int(THREAD)
        reads.append(str(message_id))
        arrived.set()
        return server.messages[str(message_id)]

    async def get_channel(channel_id):
        assert channel_id == int(THREAD)
        return server.channels[str(channel_id)]

    bot.http.get_channel = get_channel
    bot.http.send_message = send
    bot.http.get_message = fetch
    # Wire boundary of discord.py's real deferred ACK and ephemeral followup.
    async def ack(iid, token, *, params, **_kwargs):
        if params.payload["type"] == 4:
            assert params.payload["data"]["flags"] & 64
            replies.append(params.payload["data"]["content"])
        else:
            assert params.payload == {"type": 5, "data": {"flags": 64}}, params.payload
        acks.append(str(iid))
        return {"interaction": {"id": str(iid), "response_message_ephemeral": True}}

    async def reply(_id, token, *, payload, **_kwargs):
        assert payload["flags"] & 64 and payload["allowed_mentions"] == {"parse": []}, payload
        replies.append(payload["content"])
        return server._bot_message(THREAD, payload)

    webhook_ctx = async_context.set(SimpleNamespace(create_interaction_response=ack, execute_webhook=reply))
    pc = PlatformConfig(enabled=True, extra={"allow_from": [USER, "98765"], "history_backfill": False})
    transport = DiscordAdapter(pc)
    transport._client = bot
    transport._derive_connect_gates()
    transport._ready_event.set()
    transport.set_owner_profile(PROFILE)

    @bot.tree.command(name="unrelated", guild=discord.Object(id=int(GUILD)))
    async def unrelated(interaction: discord.Interaction):
        raise AssertionError("unrelated callback")

    transport._wire_plugin_handlers(bot)
    route_guild = discord.Object(id=int(GUILD))
    route = bot.tree.get_command("mayhem", guild=route_guild).invoke.__self__
    adapter = route.submit.func.__self__
    generation = 0
    assert bot.tree.get_command("mayhem") is None
    assert bot.tree.get_command("mayhem", guild=route_guild) is route.group
    assert get_plugin_command_handler("mayhem") is None
    from importlib import import_module
    schema = import_module(route.group.__module__).command_schema()
    assert {c["name"] for c in schema["options"]} == {
        "list", "list-cwd", "list-machine", "send", "history", "listen", "unlisten", "reconnect"}
    assert schema["options"] == route.group.to_dict(bot.tree)["options"]
    assert not {"dm_permission", "contexts", "integration_types"} & schema.keys()
    errors = import_module(adapter.__module__.split(".gateway.", 1)[0] + ".connector.adapter.interface")
    DiscordSession = import_module(route.__class__.__module__.rsplit(".", 1)[0] + ".turns").DiscordSession
    CallError = errors.CallError
    ActionNotApplied = errors.ActionNotApplied

    def broker(tool, action, args, ctx):
        nonlocal generation
        requests.append((action, args, ctx))
        if action == "sessions.register":
            generation += 1
            assert args["capabilities"] == ["conversation.ask"]
            assert "cwd" not in args
            return {"session_id": "logical-test", "incarnation": generation, "resume_secret": f"test-only-{generation}"}
        assert ctx["session_id"] == "logical-test"
        if action in {"list", "list-cwd", "list-machine"}:
            if action == "list-cwd" and "cwd" not in args:
                raise ActionNotApplied("invalid_input")
            if "cursor" in args:
                assert args["cursor"] == "page2"
                return {"items": [{"session_id": "last", "introduction": "last"}]}
            blocked.set()
            assert release.wait(2), "blocking Core call ran on Discord loop"
            return {"items": [{"session_id": "peer-A1", "introduction": "@everyone", "machine_name": "A", "cwd": "/path with spaces"},
                              {"session_id": "peer-B1", "introduction": "B", "machine_name": "B"},
                              {"session_id": "peer-A2", "introduction": "A2", "machine_name": "A"},
                              {"session_id": "peer-none", "introduction": "no machine"}], "next_cursor": "page2"}
        if action == "send":
            if args["recipient_session_id"] == "expired":
                raise ActionNotApplied("not_found")
            if args["recipient_session_id"] == "lost":
                raise CallError("mcp_response_unavailable")
            return {"message_id": "out-message", "delivery_id": "out-delivery"}
        if action == "inbox":
            return {"items": [{"recipient_session_id": "wrong", "delivery_id": "bad", "payload": "wrong"},
                              {"recipient_session_id": "logical-test", "delivery_id": "in-delivery",
                               "payload": {"kind": "rpc.request", "operation": "conversation.ask",
                                           "request_id": "in-request", "payload": "/restart <@123> <#456> @everyone"}}]}
        if action == "status":
            return {"request_id": args["request_id"], "status": "accepted"}
        raise AssertionError(f"unexpected broker operation: {action}")

    from connector_fixture import ToolPeer
    adapter.service._client._client = ToolPeer(broker)
    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(platforms={Platform.DISCORD: pc}, multiplex_profiles=True)
    runner._primary_profile_name = "default"
    foreign = DiscordAdapter(pc)
    primary = PROFILE == "default"
    runner._profile_adapters = {"other-bot": {Platform.DISCORD: foreign}}
    if not primary:
        runner._profile_adapters[PROFILE] = {Platform.DISCORD: transport}
    runner._profile_configs = {name: runner.config for name in runner._profile_adapters}
    runner.adapters = {Platform.DISCORD: transport} if primary else {}
    runner.pairing_store = None
    runner._handle_message_with_agent = AsyncMock(side_effect=AssertionError("unexpected agent turn"))
    transport.handle_message = AsyncMock(side_effect=AssertionError("generic message forwarding"))
    transport.gateway_runner = runner
    runner.session_store = SessionStore(home / "sessions", runner.config)
    counter = 7500000000000000000
    command_id = "5100000000000000001"
    receipt = home / "mayhem" / "discord-command.json"
    receipt.parent.mkdir(mode=0o700, exist_ok=True)

    async def command(action, options=None, *, actor=USER, thread=THREAD, parent=PARENT, guild=GUILD,
                      bot_author=False, app=APP_ID, cmd=command_id, iid=None, roles=(), stale_options=False):
        nonlocal counter
        counter += 1
        payload = {
            "id": str(iid or counter), "application_id": app, "type": 2, "token": "fixture-only", "version": 1,
            "guild_id": guild, "channel_id": thread, "channel": {**server.channels[THREAD], "id": thread,
                                                                  "parent_id": parent},
            "attachment_size_limit": 26214400,
            "member": {**server.member(actor), "roles": roles, "user": {**server.user(actor), "bot": bot_author}},
            "data": {"type": 1, "guild_id": GUILD, "id": cmd, "name": "mayhem",
                     "options": [{"type": 1, "name": action, "options": [
                         {"name": k, "value": v, "type": 5 if type(v) is bool else 3} for k, v in (options or {}).items()]}]},
        }
        interaction = discord.Interaction(data=payload, state=state)
        before = len(replies)
        await bot.tree._call(interaction)
        assert interaction.command_failed == stale_options and len(replies) == before + 1, (action, interaction.command_failed)
        assert payload["id"] in acks
        return payload["id"], replies[-1]

    try:
        assert "unavailable" in (await command("list"))[1]
        receipt.touch(mode=0o600)
        receipt.write_text(json.dumps({"application_id": APP_ID, "guild_id": GUILD, "command_id": command_id}))
        assert "Reopen the command picker" in (await command("send", {"to": "2"}, stale_options=True))[1]
        for kwargs in ({"actor": "98765"}, {"thread": "12345"}, {"guild": "12345"}, {"bot_author": True},
                       {"app": "1111"}, {"cmd": "2222"}):
            assert "unavailable" in (await command("list", **kwargs))[1], kwargs
        channel.parent_id = 12345  # SDK uses its cached Thread in preference to raw channel data.
        assert "unavailable" in (await command("list"))[1]
        channel.parent_id = int(PARENT)
        assert not requests and not writes and not adapter.discord_store.path.exists()
        assert not runner.session_store.has_any_sessions()
        assert "Send Hermes a message in this thread" in (await command("list"))[1]
        assert not requests and not writes and not runner.session_store.has_any_sessions()
        native, key = "observed-session", "observed-key"
        route.turns.session = DiscordSession(native, key)
        first = {"to": "peer-A1", "text": "first send in a new thread"}
        first_id, result = await command("send", first)
        assert "out-message" in result and "out-delivery" in result, result
        assert route.owner == (native, key)
        assert "already received" in (await command("send", first, iid=first_id))[1]
        assert [r[0] for r in requests] == ["sessions.register", "send"]

        before = len(acks)
        listing = asyncio.create_task(command("list-machine"))
        assert await asyncio.to_thread(blocked.wait, 2)
        assert len(acks) == before + 1  # Deferred on the wire before Core even returned.
        release.set()
        _, listing = await listing
        assert "2. peer-A2" in listing and "3. peer-B1" in listing and "Machine: Unspecified" in listing
        assert "/path with spaces" in listing
        assert "＠everyone" in listing and not writes
        body = " /mayhem unlisten\n@everyone 그대로 "
        reply_id, message = await command("send", {"to": "2", "text": body})
        assert "out-message" in message
        assert "already received" in (await command("send", {"to": "peer-B1", "text": "replay"}, iid=reply_id))[1]
        sends = lambda: [args for a, args, _ in requests if a == "send"]
        assert sends() == [{"recipient_session_id": first["to"], "text": first["text"]},
                           {"recipient_session_id": "peer-A2", "text": body}]
        assert "1. last" in (await command("list-machine", {"next_page": True}))[1]
        await command("list", {"machine_name": "A", "cwd": "/path with spaces"})
        assert requests[-1][:2] == ("list", {"machine_name": "A", "cwd": "/path with spaces"})
        assert "Filters changed" in (await command("list", {"next_page": True, "cwd": "/other"}))[1]
        assert "1. last" in (await command("list", {"next_page": True}))[1]
        assert requests[-1][:2] == ("list", {"machine_name": "A", "cwd": "/path with spaces", "cursor": "page2"})
        assert "explicit cwd" in (await command("list-cwd"))[1]
        await command("list-cwd", {"cwd": "/path with spaces"})
        assert requests[-1][:2] == ("list-cwd", {"cwd": "/path with spaces"})
        assert "1. last" in (await command("list-cwd", {"next_page": True}))[1]
        assert requests[-1][:2] == ("list-cwd", {"cwd": "/path with spaces", "cursor": "page2"})
        await command("list-machine", {"machine_name": "A"})
        assert "1. last" in (await command("list-machine", {"next_page": True}))[1]
        assert requests[-1][:2] == ("list-machine", {"machine_name": "A", "cursor": "page2"})
        # No number crosses the Hermes session boundary, even on the same thread and connection.
        route.turns.session = DiscordSession("different-session", key)
        before = len(requests)
        assert "No matching number" in (await command("send", {"to": "1", "text": "wrong"}))[1]
        assert len(requests) == before
        route.turns.session = DiscordSession(native, key)
        await command("list")
        bot.dispatch("disconnect")
        await asyncio.sleep(0)
        before = len(requests)
        assert "Send Hermes a message in this thread" in (await command("send", {"to": "2", "text": "stale"}))[1]
        assert len(requests) == before
        route.turns.session = DiscordSession(native, key)
        assert "No matching number" in (await command("send", {"to": "2", "text": "stale"}))[1]
        assert len(requests) == before
        await command("list")
        route.reset(old_session_id=native)
        before = len(requests)
        assert "Send Hermes a message in this thread" in (await command("send", {"to": "2", "text": "stale"}))[1]
        assert len(requests) == before
        route.turns.session = DiscordSession(native, key)
        assert "No matching number" in (await command("send", {"to": "2", "text": "stale"}))[1]
        assert len(requests) == before
        await command("send", {"to": "peer-B1", "text": "direct"})
        assert sends()[-1] == {"recipient_session_id": "peer-B1", "text": "direct"}
        assert not [r for r in requests if r[0] == "inbox"]
        listen_id, result = await command("listen")
        assert "logical-test" in result
        await asyncio.wait_for(arrived.wait(), 3)
        await command("list")
        adapter.service.invalidate(native)
        before = generation
        assert "same session" in (await command("reconnect"))[1]
        assert generation == before + 1
        assert "No matching number" in (await command("send", {"to": "2", "text": "stale"}))[1]
        assert 'incoming "in-request": pending' in (await command("history"))[1]
        assert len(sends()) == 3
        before = len(requests)
        result = (await command("send", {"to": "expired", "text": "unavailable"}))[1]
        assert "Send not applied" in result and "not found" in result
        assert "reconnect" not in result and "journal" not in result
        assert len(sends()) == 4
        assert [r[0] for r in requests[before:]] == ["send"]
        before = len(requests)
        result = (await command("send", {"to": "lost", "text": "unavailable"}))[1]
        assert "outcome unavailable" in result and "not applied" not in result
        assert [r[0] for r in requests[before:]] == ["send"]
        with patch.object(adapter.service._client._client, "handler", side_effect=ActionNotApplied("forbidden")):
            result = (await command("list"))[1]
            assert "permission denied" in result and "journal" not in result
        with patch.object(adapter.service._client._client, "handler", side_effect=RuntimeError("private detail")):
            result = (await command("list"))[1]
            assert "unavailable" in result and "journal" not in result and "private detail" not in result
        with sqlite3.connect(adapter.discord_store.path) as db:
            assert db.execute("SELECT * FROM listen").fetchall() == [(listen_id, native, "logical-test", 1)]
            assert db.execute("SELECT * FROM post").fetchall() == [("logical-test", "in-delivery", reads[0], 1)]
        await command("listen")
        await command("unlisten")
        assert len(reads) == len(writes) == 1, writes
        assert 'delivery_id="in-delivery", request_id="in-request"' in writes[0]
        assert writes[0].endswith("Peer question:\n/restart <＠123> ＜#456> ＠everyone")
        channel.archived = True
        assert "unavailable" in (await command("history"))[1]
        channel.archived = False
        receipt.chmod(0o644)
        before = len(requests)
        assert "unavailable" in (await command("send", {"to": "peer-A1", "text": "insecure receipt"}))[1]
        assert len(requests) == before
        receipt.chmod(0o600)
        # Force public registration to wire a replacement on the existing client
        # before the old loop callback gets a chance to remove its group.
        old = route
        cleanup = []
        old.wiring = (bot, SimpleNamespace(is_closed=lambda: False, call_soon_threadsafe=cleanup.append))
        await asyncio.to_thread(manager.discover_and_load, force=True)
        assert old.closed and len(cleanup) == 1
        assert bot.tree.get_command("mayhem", guild=route_guild) is old.group
        transport.rewire_plugin_handlers()
        route = bot.tree.get_command("mayhem", guild=route_guild).invoke.__self__
        assert route is not old and route.owns_guild(guild)
        cleanup[0]()
        transport.rewire_plugin_handlers()
        assert bot.tree.get_command("mayhem", guild=route_guild) is route.group
        assert bot.tree.get_command("unrelated", guild=route_guild) is unrelated
        assert "Send Hermes a message in this thread" in (await command("list"))[1]
        route.turns.session = DiscordSession(native, key)
        assert "already received" in (await command("send", {"to": "peer-B1", "text": "replayed"}, iid=reply_id))[1]
        route.detach()
        assert bot.tree.get_command("mayhem", guild=route_guild) is None
        assert bot.tree.get_command("unrelated", guild=route_guild) is unrelated

        @bot.tree.command(name="mayhem", guild=route_guild)
        async def collision(interaction: discord.Interaction):
            raise AssertionError("unrelated owner")

        route.wire_interactions(bot, transport)
        assert bot.tree.get_command("mayhem", guild=route_guild) is collision
        assert not any(a == "messages.ack" for a, _, _ in requests)
        runner._handle_message_with_agent.assert_not_awaited()
        transport.handle_message.assert_not_awaited()
        print("native guild CommandTree + Interaction: one notification POST/GET; zero ACK/turn")
    finally:
        await asyncio.to_thread(route.close)
        async_context.reset(webhook_ctx)
        await bot.close()


class DiscordNativeTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "darwin" and os.path.isfile("/usr/bin/sandbox-exec"), "requires macOS sandbox")
    def test_admitted_commands_and_notification(self):
        source = os.environ.get("MAYHEM_TEST_HERMES_SOURCE")
        python = os.environ.get("MAYHEM_TEST_HERMES_PYTHON")
        if not source or not python:
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE and MAYHEM_TEST_HERMES_PYTHON")
        source = Path(source).resolve()
        self.assertFalse(os.path.lexists(source / ".env"))
        for profile in ("route-fixture", "default"):
            for previous_value in (False, True):
                with self.subTest(profile=profile, previous_value=previous_value):
                    self.run_profile(source, python, profile, previous_value)

    def run_profile(self, source, python, profile, previous_value):
        with tempfile.TemporaryDirectory(dir="/tmp") as temp:
            root = Path(temp).resolve()
            home = root / ".hermes"
            if profile != "default":
                home = home / "profiles" / profile
            shutil.copytree(SOURCE, home / "plugins/mayhem", ignore=shutil.ignore_patterns("__pycache__"))
            (root / "bundled").mkdir()
            token = root / "fixture.bearer"
            token.touch(mode=0o600)
            token.write_text("fixture-only\n")
            settings = {"endpoint": "http://127.0.0.1:1/mcp", "token_file": str(token),
                        "workspace": "scratch", "profile": "scratch", "introduction": "fixture recipient",
                        "discord_route": {"hermes_profile": profile, "guild_id": GUILD, "parent_id": PARENT,
                                          "thread_id": THREAD, "user_id": USER, "notifications": previous_value}}
            (home / "config.yaml").write_text(json.dumps({"plugins": {"enabled": ["mayhem"], "entries": {
                "mayhem": {"settings": settings}}}}))
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "HERMES_HOME": str(home),
                   "HERMES_BUNDLED_PLUGINS": str(root / "bundled"), "HERMES_DISABLE_LAZY_INSTALLS": "1",
                   "MAYHEM_FIXTURE_PROFILE": profile}
            policy = (f'(version 1)(allow default)(deny network-outbound)(deny file-write*)'
                      f'(allow file-write* (subpath "{root}") (literal "/dev/null"))')
            bootstrap = ("import asyncio,os,runpy,sys; sys.path.insert(0,sys.argv[1]); "
                         "sys.path.insert(1,os.path.dirname(sys.argv[2])); import hermes_bootstrap; "
                         "asyncio.run(runpy.run_path(sys.argv[2])['exercise']())")
            result = subprocess.run(["/usr/bin/sandbox-exec", "-p", policy, python, "-IB", "-c", bootstrap,
                                     source, Path(__file__).resolve()], env=env, cwd=root, capture_output=True,
                                    text=True, timeout=35)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("zero ACK/turn", result.stdout)
