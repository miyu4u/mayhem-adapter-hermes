"""A scoped Discord agent turn in the installed Hermes gateway, without external network access."""

import asyncio
from contextlib import contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from threading import Event, Thread
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch


PROFILE = "chat-fixture"
GUILD, PARENT, THREAD, USER = "1200000000000000001", "2300000000000000002", "3400000000000000003", "4500000000000000004"
PEER = "logical-peer"
REVIEW_NOTE = "Fixture review note: use the side entrance."
STEPS = (
    ("send", {"recipient_session_id": PEER, "text": "a message"}), ("list", {}),
    ("ask", {"recipient_session_id": PEER, "text": "a question"}), ("inbox", {}),
    ("reply", {"request_id": "incoming", "text": "an answer"}), ("status", {"request_id": "outgoing"}),
)


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        tools = [tool["function"]["name"] for tool in request.get("tools", [])]
        direct = self.server.direct
        last = (request.get("messages") or [{}])[-1]
        if (direct and self.server.first_functions is None and last.get("role") == "user"
                and "Please talk with the review peer." in str(last.get("content"))):
            self.server.first_functions = {t["function"]["name"]: t["function"] for t in request.get("tools", [])}
        if last.get('role') == 'user' and 'Mayhem idle thread probe' in str(last.get('content')):
            self.server.wake_requests += 1
            message, finish = {'role': 'assistant', 'content': 'Idle thread response.'}, 'stop'
        elif "tool_call" in tools or (direct and "mayhem" in tools):
            if not direct:
                assert "mayhem_ops" not in tools and "mayhem_topics" not in tools
            prior = [m for m in request["messages"] if m["role"] == "tool"]
            self.server.results[:] = [m["content"] for m in prior]
            if len(prior) < len(STEPS):
                op, args = STEPS[len(prior)]
                message = {"role": "assistant", "tool_calls": [{"id": "fixture-" + op, "type": "function",
                           "function": {"name": "tool_call", "arguments": json.dumps({"calls": [{
                               "name": "mayhem", "arguments": {"action": op, "args": args}}]})}}]}
                if direct:
                    message["tool_calls"][0]["function"] = {"name": "mayhem", "arguments": json.dumps({"action": op, "args": args})}
                finish = "tool_calls"
            else:
                message, finish = {"role": "assistant", "content": "Fixture conversation complete."}, "stop"
        else:
            message, finish = {"role": "assistant", "content": "Fixture"}, "stop"
        base = {"id": "chatcmpl-fixture", "model": "fixture-model", "created": 1}
        if request.get("stream"):
            if "tool_calls" in message:
                message["tool_calls"][0]["index"] = 0
            chunks = [{**base, "object": "chat.completion.chunk", "choices": [
                {"index": 0, "delta": delta, "finish_reason": why}]} for delta, why in [(message, None), ({}, finish)]]
            body = b"".join(("data: " + json.dumps(chunk) + "\n\n").encode() for chunk in chunks) + b"data: [DONE]\n\n"
            content_type = "text/event-stream"
        else:
            body = json.dumps({**base, "object": "chat.completion", "choices": [
                {"index": 0, "message": message, "finish_reason": finish}],
                "usage": {"prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11}}).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


async def exercise(with_document, reload_plugin=False):
    import discord
    from discord.ext.commands import Bot
    from gateway.config import GatewayConfig, Platform, PlatformConfig
    from gateway.platforms.event import MessageType
    from gateway.run import GatewayRunner, _profile_runtime_scope
    from gateway.session import build_session_context
    from gateway.session_authorities import SessionAuthorities
    from gateway.session_authority import initialize_session_authority
    from gateway.session_context import clear_session_vars, scoped_session_key, set_session_vars
    from gateway.session_identity import replace_source, resolve_identity
    from hermes_cli.plugins import get_plugin_manager
    from hermes_cli.lifecycle import invoke_hook
    from hermes_constants import get_hermes_home
    from mayhem_interconnect_adapter_hermes.session import LegacySessionAdapter, SessionAdapter, SessionStorage
    from model_tools import handle_function_call
    from plugins.platforms.discord.adapter import DiscordAdapter
    from tests.fakes.platforms.discord_standin import DiscordStandin
    from tools.registry import registry

    root = get_hermes_home()
    home = root / "profiles" / PROFILE
    pc = PlatformConfig(enabled=True, token="fixture-discord", extra={"allow_from": [USER], "history_backfill": False})
    runner = GatewayRunner(GatewayConfig(platforms={Platform.DISCORD: pc}, sessions_dir=root / "sessions",
                                         multiplex_profiles=True))
    runner.config._runtime_profile_homes = [("default", root), (PROFILE, home)]
    runner._primary_profile_name = "default"
    runner.session_authorities = SessionAuthorities(root, multiplexed=True)
    server = DiscordStandin()
    server.add_text_channel(PARENT, "parent")
    bot = Bot(command_prefix="!", intents=discord.Intents.none())
    await bot._async_setup_hook()
    state = bot._connection
    state.user = discord.ClientUser(state=state, data=server._bot_user())
    guild = discord.Guild(data=server._guild_payload(), state=state)
    state._add_guild(guild)
    channel = discord.Thread(guild=guild, state=state, data=server._make_thread(PARENT, THREAD, {"name": "target"}))
    guild._add_thread(channel)
    bot._ready.set()
    transport = DiscordAdapter(pc)
    transport._text_batch_delay_seconds = 0
    transport._client = bot
    transport._derive_connect_gates()
    transport.gateway_runner = runner
    runner._profile_adapters = {PROFILE: {Platform.DISCORD: transport}}
    runner._profile_configs = {PROFILE: runner.config}
    calls = []
    registration = "chat-logical"
    with _profile_runtime_scope(home):
        authority = await initialize_session_authority(runner, profile_id=str(home), instance_id="fixture", register=False)
        runner.session_authorities.add(home, authority, PROFILE)
        manager = get_plugin_manager()
        manager.discover_and_load()
        transport._wire_plugin_handlers(bot)
        route_guild = discord.Object(id=int(GUILD))
        group = bot.tree.get_command("mayhem", guild=route_guild)
        if reload_plugin:
            previous = group.invoke.__self__
            await asyncio.to_thread(manager.discover_and_load, force=True)
            transport.rewire_plugin_handlers()
            group = bot.tree.get_command("mayhem", guild=route_guild)
            assert previous.closed and group.invoke.__self__ is not previous
        route = group.invoke.__self__
        adapter = route.submit.func.__self__
        assert route.connection == (bot, asyncio.get_running_loop())

    def broker(tool, action, args, ctx):
        calls.append((action, args, ctx))
        if action == "sessions.register":
            generation = 2 if args.get("resume_session_id") == "chat-logical" else 1
            return {"session_id": args.get("resume_session_id", registration), "incarnation": generation,
                    "resume_secret": f"private-fixture-{generation}"}
        assert ctx["session_id"] in {"chat-logical", "gateway-local-logical", "standalone-logical"}
        return {"list": {"items": [{"session_id": PEER, "introduction": "Peer"}]},
                "list-cwd": {"items": [{"session_id": PEER, "introduction": "Peer"}]},
                "list-machine": {"items": [{"session_id": PEER, "introduction": "Peer"}]},
                "send": {"message_id": "message", "delivery_id": "delivery"},
                "ask": {"request_id": "outgoing", "status": "accepted"},
                "inbox": {"items": [{"delivery_id": "question", "payload": {"kind": "rpc.request",
                           "operation": "conversation.ask", "request_id": "incoming",
                           "payload": "Which section still needs review?"}},
                           {"delivery_id": "question-2", "payload": {"kind": "rpc.request",
                            "operation": "conversation.ask", "request_id": "weird@id\n",
                            "payload": "Hello @peer\x01"}}]},
                "reply": {"request_id": "incoming", "status": "succeeded"},
                "status": {"request_id": "outgoing", "status": "succeeded", "result": "reviewed"}}[action]

    from connector_fixture import ToolPeer
    adapter.service._client._client = ToolPeer(broker)
    events = []

    async def collect(event):
        events.append(event)

    transport.handle_message = collect
    attachments = [server.attachment("review.txt", REVIEW_NOTE.encode(), "text/plain")] if with_document else []
    data = server.inbound_message(THREAD, USER, f"<@{bot.user.id}> Please talk with the review peer.",
                                  mentions=[str(bot.user.id)], attachments=attachments, dispatch=False)
    message = state.create_message(channel=channel, data=data)
    try:
        if with_document:
            attachment, = attachments
            with patch.object(bot.http, "get_from_cdn", AsyncMock(return_value=server.files[attachment["id"]])) as cdn:
                assert await transport._dispatch_discord_message(message)
            cdn.assert_awaited_once_with(attachment["url"])
        else:
            assert await transport._dispatch_discord_message(message)
        event, = events
        assert event.message_type == (MessageType.DOCUMENT if with_document else MessageType.TEXT)
        assert (REVIEW_NOTE in event.text) == with_document

        # Public hook sequence requires both SDK-observed human ingress and
        # gateway admission; neither an admission alone nor bot/webhook
        # ingress may establish a session pin.
        from importlib import import_module
        turns_module = import_module(type(route.turns).__module__)
        turns = turns_module.DiscordTurns(route.settings, owns_guild=route.owns_guild, rotated=lambda: None)
        source = {"chat_type": "thread", "scope_id": GUILD, "parent_chat_id": PARENT,
                  "chat_id": THREAD, "thread_id": THREAD, "user_id": USER}
        env = {"PLATFORM": "discord", "CHAT_TYPE": "thread", "SCOPE_ID": GUILD,
               "PARENT_CHAT_ID": PARENT, "CHAT_ID": THREAD, "THREAD_ID": THREAD,
               "ACTOR_ID": USER, "ID": "fixture-native", "KEY": "fixture-key",
               "MESSAGE_ID": event.message_id}
        with patch.object(turns_module, "session_env", side_effect=env.get):
            def admit():
                turns.admit("fixture-key", "discord", source, event.message_id)

            def begin():
                turns.begin("fixture-native", "fixture-turn")

            admit()
            begin()
            assert turns.current() is None
            for author_bot, webhook in ((True, None), (False, "5600000000000000005")):
                payload = {**data, "author": {**data["author"], "bot": author_bot}, "webhook_id": webhook}
                raw = state.create_message(channel=channel, data=payload)
                turns.observe(replace(event, raw_message=raw))
                admit()
                begin()
                assert turns.current() is None
            turns.observe(event)
            begin()
            assert turns.current() is None
            admit()
            begin()
            pin = turns.current()
            assert (pin.native, pin.key) == ("fixture-native", "fixture-key")
            assert turns.permits("fixture-native", "fixture-turn")
            assert not turns.permits("fixture-native", "other-turn")
            turns.end("fixture-native", "fixture-turn")
            assert not turns.permits("fixture-native", "fixture-turn")
            begin()  # admission is single-use
            assert not turns.permits("fixture-native", "fixture-turn")

        handler = runner._make_profile_message_handler(PROFILE)
        response = await asyncio.wait_for(handler(event), 40)
        assert response and "Fixture conversation complete" in response, (response, calls)
        assert [a for a, _, _ in calls] == ["sessions.register", *(a for a, _ in STEPS)], calls
        assert [(a, args) for a, args, _ in calls[1:]] == list(STEPS)
        assert not route.active

        with _profile_runtime_scope(home):
            key = runner._session_key_for_source(event.source)
            entry = runner.session_store.lookup_by_session_key(key)
            pin = route.turns.current()
            assert pin is not None and (pin.native, pin.key) == (entry.session_id, key)
            binding = adapter.service.current_binding(entry.session_id)
            assert binding.session_id == "chat-logical" and len(calls) == 7
            if reload_plugin:
                from gateway.platforms.base import SendResult
                from hermes_cli.plugins import PluginContext, PluginManifest

                replied = asyncio.Event()
                targets = []

                async def capture_reply(chat_id, content, **kwargs):
                    if 'Idle thread response.' in content:
                        targets.append(str(chat_id))
                        replied.set()
                    return SendResult(success=True, message_id='fixture-reply')

                runner._wire_adapter_handlers(transport, message_handler=handler)
                runner._gateway_loop = asyncio.get_running_loop()
                runner._running = True
                manager.set_gateway_message_injector(runner, runner._schedule_plugin_message_injection)
                ctx = PluginContext(PluginManifest(name='mayhem', key='mayhem', source='user'), manager)
                try:
                    with patch.object(transport, 'send', capture_reply):
                        assert ctx.inject_message('Mayhem idle thread probe', session_key=key)
                        await asyncio.wait_for(replied.wait(), 12)
                        assert targets == [THREAD], targets
                        assert len(calls) == 7, calls
                finally:
                    manager.clear_gateway_message_injector(runner)
                    runner._running = False
            attack = {"action": "send", "args": {"recipient_session_id": PEER, "text": "wrong turn"}}
            expected = {"error": "discord_human_turn_required"}
            slot = runner._session_state(key).turn
            slot.agent = SimpleNamespace(session_id=entry.session_id, _current_turn_id="live")
            def invoke(**changes):
                ids = {"tool_call_id": "fixture-forged", "turn_id": "live", "session_id": entry.session_id, **changes}
                return json.loads(handle_function_call("mayhem", attack, **ids))

            @contextmanager
            def during(e):
                slot.event = e
                with runner._session_env_scope(build_session_context(e.source, runner.config, entry, e)):
                    yield
                slot.event = None

            assert invoke() == expected  # stale ids in an idle/CLI/cron context
            with during(event):
                assert json.loads(registry.dispatch("mayhem", attack, session_id=entry.session_id,
                                                    tool_call_id="forged")) == expected
                assert invoke(turn_id="past") == expected and invoke(tool_call_id=None) == expected
                assert invoke(session_id="foreign") == expected
                slot.event = replace(event)
                assert invoke() == expected  # copied context, route since taken by a new event
                slot.event = event
                event.absorb_turn_input(replace(event, user_id="other"))
                assert invoke() == expected
                event.user_id = None
            bad = [replace(event, internal=True), replace(event, inherit_channel_pin=True),
                   replace(event, raw_message=None), replace(event, message_type=MessageType.COMMAND)]
            wake = replace(event)
            wake.set_turn_origin("delegation_result")
            bad.append(wake)
            for change in ({"thread_id": "42"}, {"parent_chat_id": "42"}, {"scope_id": "42"}, {"user_id": "42"},
                           {"is_bot": True}, {"delivered_via_upstream_relay": True}, {"chat_type": "dm"}):
                bad.append(replace(event, source=replace_source(event.source, **change)))
            foreign = replace(event.source, profile="foreign")
            resolve_identity(foreign, runner=runner, adapter=DiscordAdapter(pc), transport_profile="foreign")
            bad.append(replace(event, source=foreign))
            for e in bad:
                with during(e):
                    assert invoke() == expected
            assert len(calls) == 7, calls
            # The same installed profile must also serve independent native TUI
            # sessions, even with no Discord event or ready connection.
            route.connection = None
            bot._ready.clear()
            local_steps = (
                *STEPS, ("list-cwd", {"cwd": "/fixture"}), ("list-machine", {"machine_name": "fixture-machine"}),
            )
            for native, logical, surface in (
                ("gateway-local-native", "gateway-local-logical", "gateway"),
                ("standalone-native", "standalone-logical", "standalone"),
            ):
                registration = logical
                cwd = str(home / native)
                with SessionStorage(LegacySessionAdapter(), SessionAdapter()) as db:
                    db.create_session(native, "tui", cwd=cwd)
                # See GatewayRunner._set_session_env and tui_gateway.server._set_session_context.
                tokens = set_session_vars(platform="local" if surface == "gateway" else "",
                                          source="" if surface == "gateway" else "tui",
                                          session_id=native, session_key=native, profile=PROFILE)
                try:
                    start = len(calls)
                    for action, args in local_steps:
                        result = json.loads(handle_function_call(
                            "mayhem", {"action": action, "args": args}, session_id=native,
                            turn_id="local-turn", tool_call_id=f"{surface}-{action}"))
                        assert "error" not in result, (surface, action, result)
                        if action in {"list", "list-cwd", "list-machine"}:
                            assert result["items"][0]["session_id"] == PEER
                        elif action == "send":
                            assert result["message_id"] == "message"
                        elif action == "ask":
                            assert result["request_id"] == "outgoing"
                        elif action == "inbox":
                            assert result["items"][0]["payload"]["request_id"] == "incoming"
                            assert result["items"][1]["payload"]["request_id"] == "weird@id\n"
                            assert result["items"][1]["payload"]["payload"] == "Hello ＠peer\\u0001"
                            assert all("reply_example" not in item and "delivery_note" not in item
                                       for item in result["items"])
                        elif action == "reply":
                            assert result["request_id"] == "incoming"
                        else:
                            assert result["result"] == "reviewed"
                    local_calls = calls[start:]
                    assert [a for a, _, _ in local_calls] == [
                        "sessions.register", *(a for a, _ in local_steps)
                    ], local_calls
                    assert [(a, args) for a, args, _ in local_calls[1:]] == list(local_steps)
                    assert all(ctx["session_id"] == logical for _, _, ctx in local_calls[1:])
                    before = len(calls)
                    local_binding = adapter.service.current_binding(native)
                    assert local_binding.session_id == logical and logical != binding.session_id
                    assert len(calls) == before
                    result = json.loads(registry.dispatch("mayhem", {"action": "list-cwd", "args": {}},
                                                          session_id=native))
                    assert result["items"][0]["session_id"] == PEER
                    assert calls[-1][:2] == ("list-cwd", {"cwd": cwd})
                    before = len(calls)
                    for foreign_id in ("foreign", entry.session_id):
                        result = json.loads(handle_function_call(
                            "mayhem", attack, session_id=foreign_id,
                            turn_id="local-turn", tool_call_id=f"{surface}-foreign"))
                        assert "error" in result, (surface, foreign_id, result)
                    assert len(calls) == before, calls[before:]
                finally:
                    clear_session_vars(tokens)

            # A configured Discord thread must not consume, start or close an
            # Ink receiver. Observe the broker calls made by actual lifecycle
            # dispatch before either native conversation has a first user turn.
            polled = Event()
            received = []
            def receive_broker(_tool, action, args, ctx):
                received.append((action, args, ctx))
                if action == "sessions.register":
                    return {"session_id": "idle-ink", "incarnation": 1, "resume_secret": "fixture"}
                assert ctx["session_id"] == "idle-ink"
                if action == "inbox":
                    polled.set()
                    return {"items": []}
                assert action == "sessions.close"
                return {}

            adapter.service._client._client.handler = receive_broker
            with scoped_session_key(key):
                invoke_hook("on_session_open", session_id=entry.session_id, platform="discord", reason="resume")
                invoke_hook("pre_llm_call", session_id=entry.session_id)
                invoke_hook("on_session_finalize", session_id=entry.session_id)
            assert not received
            with scoped_session_key("idle-ink-route"):
                invoke_hook("on_session_open", session_id="idle-ink-native", platform="tui", reason="create")
                assert not polled.is_set()
                assert adapter.ink_reference("idle-ink-native", "idle-ink-route").deliver is None
                invoke_hook("on_session_open", session_id="idle-ink-native", platform="tui", reason="resume")
            assert await asyncio.to_thread(polled.wait, 3), received
            assert sum(action == "sessions.register" for action, *_ in received) == 1
            assert received[0][0] == "sessions.register"
            assert "messages.receipt.context_enqueued" in received[0][1]["capabilities"]
            invoke_hook("on_session_finalize", session_id="idle-ink-native")
            assert received[-1][0] == "sessions.close"
    finally:
        await asyncio.to_thread(adapter.unload)
        await asyncio.to_thread(route.close)
        await bot.close()


@unittest.skipUnless(sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").is_file(), "requires macOS sandbox")
class DiscordChatTests(unittest.TestCase):
    def test_authorized_discord_turn_and_deferred_tool(self):
        self.run_chat("text", reload_plugin=True)

    def test_discussion_with_attached_document(self):
        self.run_chat("document")

    def run_chat(self, input_kind, *, direct=False, reload_plugin=False):
        source, python = (os.getenv("MAYHEM_TEST_HERMES_" + key) for key in ("SOURCE", "PYTHON"))
        if not source or not python:
            self.skipTest("set MAYHEM_TEST_HERMES_SOURCE and MAYHEM_TEST_HERMES_PYTHON")
        self.assertFalse(os.path.lexists(Path(source) / ".env"))
        with tempfile.TemporaryDirectory(dir="/tmp") as temp, ThreadingHTTPServer(("127.0.0.1", 0), Provider) as provider:
            provider.direct = direct
            provider.wake_requests = 0
            provider.first_functions = None
            root = Path(temp).resolve()
            launch = root / ".hermes"
            home = launch / "profiles" / PROFILE
            shutil.copytree(Path(__file__).resolve().parents[2] / "src/mayhem_interconnect_adapter_hermes", home / "plugins/mayhem",
                            ignore=shutil.ignore_patterns("__pycache__"))
            (root / "bundled").mkdir()
            token = root / "bearer"
            token.touch(mode=0o600)
            token.write_text("fixture-only\n")
            settings = {"endpoint": "http://127.0.0.1:1/mcp", "token_file": str(token), "workspace": "fixture",
                        "profile": "fixture", "introduction": "Fixture", "auto_receive": True, "start_turn": True,
                        "discord_route": {"hermes_profile": PROFILE,
                        "guild_id": GUILD, "parent_id": PARENT, "thread_id": THREAD, "user_id": USER}}
            config = {"plugins": {"enabled": ["mayhem"], "entries": {"mayhem": {
                        "settings": settings, "allow_gateway_injection": True}}},
                      "model": {"provider": "custom", "default": "fixture-model",
                                "base_url": f"http://127.0.0.1:{provider.server_port}/v1"},
                      "auxiliary": {"title_generation": {"enabled": False}},
                      "platform_toolsets": {"discord": ["mayhem"]}, "tools": {"tool_search": {"enabled": "off" if direct else "on"}}}
            (home / "config.yaml").write_text(json.dumps(config))
            (home / ".env").write_text(f"DISCORD_ALLOWED_USERS={USER}\nOPENAI_API_KEY=fixture-only\n")
            (launch / "config.yaml").write_text("{}")
            env = {"PATH": os.defpath, "HOME": str(root), "HERMES_HOME": str(launch), "TMPDIR": str(root),
                   "HERMES_BUNDLED_PLUGINS": str(root / "bundled"), "HERMES_DISABLE_LAZY_INSTALLS": "1"}
            policy = (f'(version 1)(allow default)(deny file-write*)(allow file-write* (subpath "{root}") (literal "/dev/null"))'
                      f'(deny network-outbound (remote ip "*:*"))(allow network-outbound (remote ip "localhost:{provider.server_port}"))')
            bootstrap = ("import asyncio,os,runpy,sys;from pathlib import Path;sys.path.insert(0,sys.argv[1]);"
                         "sys.path.insert(1,os.path.dirname(sys.argv[2]));import hermes_bootstrap;"
                         "sys.path.append(str(Path(sys.argv[2]).resolve().parents[2] / \'src\'));"
                         "asyncio.run(runpy.run_path(sys.argv[2])['exercise']("
                         "sys.argv[3] == 'document', sys.argv[4] == 'reload'))")
            provider.results = []
            thread = Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            try:
                run = subprocess.run(["/usr/bin/sandbox-exec", "-p", policy, python, "-IB", "-c", bootstrap,
                                      source, Path(__file__).resolve(), input_kind, "reload" if reload_plugin else "fresh"],
                                     cwd=root, env=env, capture_output=True,
                                     text=True, timeout=65)
            finally:
                provider.shutdown()
                thread.join()
            self.assertEqual(run.returncode, 0, run.stderr + str(provider.results))
            self.assertEqual(provider.wake_requests, int(reload_plugin))
            self.assertEqual(len(provider.results), 6)
            inbox = json.loads(provider.results[3])
            for index in (0, 3, 5):
                self.assertNotIn("payload_trust", json.loads(provider.results[index]))
            self.assertEqual(inbox["items"][0]["payload"]["request_id"], "incoming")
            self.assertEqual(inbox["items"][1]["payload"]["request_id"], "weird@id\n")
            self.assertEqual(inbox["items"][1]["payload"]["payload"], "Hello ＠peer\\u0001")
            self.assertTrue(all("reply_example" not in item and "delivery_note" not in item
                                for item in inbox["items"]))
            self.assertEqual(json.loads(provider.results[2]), {"request_id": "outgoing", "status": "accepted"})
            self.assertEqual(json.loads(provider.results[5]),
                             {"request_id": "outgoing", "status": "succeeded", "result": "reviewed"})
            return provider.first_functions