"""Assemble the native Hermes plugin for one profile."""

import os
from functools import partial
from pathlib import Path

from .binding import BindingStore
from .display import nonblank
from .gateway.delivery import Delivery
from .gateway.gateway import MayhemAdapterGateway
from .gateway.host_state import HostStateStore
from .gateway.registry import SurfaceRegistry
from .receiver import Receiver
from .service.outbound_journal import OutboundJournal
from .service.service import MayhemService
from .surface.hermes_tools import HermesToolsSurface
from .surface.ink import InkSurface


def create_receiver(delivery, *, adaptive=False, wait_ms=0, recover=None):
    return Receiver(tick=delivery.tick, heartbeat=delivery.heartbeat, attach=delivery.attach,
                    pending=delivery.pending, adaptive=adaptive, wait_ms=wait_ms, recover=recover)


def create_gateway(home, scope, introduction, client, *, machine_name=None, session_cwd=None):
    host_state = HostStateStore(home, scope)
    host_args = {"capabilities": ["conversation.ask"]}
    if machine_name:
        host_args["machine_name"] = machine_name
    cwd = session_cwd or host_state.cwd
    bindings = BindingStore(home / "mayhem" / "bindings", scope, host_args=host_args, session_cwd=cwd)
    service = MayhemService(client, bindings, introduction, OutboundJournal(home / "mayhem" / "outbound"))
    gateway = MayhemAdapterGateway(home, scope, service, host_state, SurfaceRegistry(), session_cwd=cwd)
    if client is not None:
        gateway.presence = create_receiver(Delivery(service, host_state, gateway.registry),
                                           recover=gateway._recover_route)
    return gateway


def create_ink_surface(gateway, ctx):
    return InkSurface(partial(gateway.submit, "ink"), configured=lambda: gateway.configured,
                      route_handle=gateway.ink_reference, session_cwd=gateway.session_cwd,
                      post_card=getattr(ctx, "post_card", None), inject_message=getattr(ctx, "inject_message", None))


def configure_ink_receiver(gateway, post_card, inject_message, start_turn, *, adaptive=False, wait_ms=0):
    def deliver(text, delivery_id, key):
        if start_turn:
            return inject_message(text, session_key=key)
        return post_card({"id": delivery_id, "text": text}, session_key=key)

    gateway.ink_deliver = deliver
    gateway.ink_delivery = Delivery(gateway.service, gateway.host_state, gateway.registry, start_turn=start_turn)
    gateway.receiver = create_receiver(gateway.ink_delivery, adaptive=adaptive, wait_ms=wait_ms,
                                       recover=gateway._recover_route)
    return gateway.receiver


def create_discord_surface(gateway, settings):
    from .surface.discord.surface import DiscordSurface

    store = gateway.host_state.discord(settings)
    delivery = Delivery(gateway.service, gateway.host_state, gateway.registry, discord=store)
    gateway.discord_store = store
    gateway.discord_target = settings["thread_id"]
    gateway.discord_receiver = create_receiver(delivery)
    return DiscordSurface(partial(gateway.submit, "discord"), settings=settings,
                          configured=gateway.configured, receipt=gateway.host_state.registration_receipt,
                          claim=store.claim, bind=gateway.bind_discord, stop=gateway.stop_discord,
                          fence=gateway.fence_discord, finish=gateway.finish_discord, session_cwd=gateway.session_cwd)


def register_discord_chat(ctx, surface, gateway, tools_surface):
    from .surface.discord.chat import register_chat
    from .surface.hermes_tools import TOOL, conversation_arguments, render_result

    register_chat(ctx, surface, submit=partial(gateway.submit, "discord_chat"), tool=TOOL,
                  parse=conversation_arguments, render=render_result, is_enrolled=gateway.is_ink_open,
                  enrolled=tools_surface.handle)


def _configure_receive(ctx, gateway, ink):
    from hermes_cli.config import load_config_readonly
    from hermes_cli.plugin_isolation import HOST_PROCESS_ENV, isolation_mode

    config = load_config_readonly()
    wake = ctx.get_config("start_turn", True) is True
    entry = config.get("plugins", {}).get("entries", {}).get("mayhem", {})
    if os.environ.get(HOST_PROCESS_ENV) == "1" or isolation_mode(config) != "in_process":
        gateway.receive_notice = "Automatic TUI routing requires the in-process session-open hook. Use mayhem inbox."
        return
    start_turn = wake and entry.get("allow_gateway_injection") is True
    if start_turn or ctx.has_capability("conversation.cards"):
        configure_ink_receiver(gateway, ink.post_card, ink.inject_message, start_turn,
                               adaptive=ctx.get_config("poll_mode", "fixed") == "adaptive",
                               wait_ms=ctx.get_config("poll_wait_ms", 0))
        if wake and not start_turn:
            gateway.receive_notice = "Incoming messages appear as cards without starting a turn."
    else:
        gateway.receive_notice = "Automatic display is unavailable. Use mayhem inbox."


def register(ctx):
    from hermes_constants import get_hermes_home

    from .connector.adapter.mcp_adapter import MCPAdapter
    from .connector.mcp.client import MCPClient
    from .connector.mcp.transports.interface import MCPError
    from .connector.mcp.transports.streamable_http import StreamableHTTPTransport

    def setting(key, env):
        return ctx.get_config(key, "") or os.environ.get(env, "")

    home = get_hermes_home().resolve()
    scope = {
        "workspace": setting("workspace", "MAYHEM_WORKSPACE"),
        "profile": setting("profile", "MAYHEM_PROFILE"),
    }
    introduction = setting("introduction", "MAYHEM_INTRODUCTION")
    endpoint = setting("endpoint", "MAYHEM_MCP_URL")
    token_file = setting("token_file", "MAYHEM_BEARER_TOKEN_FILE")
    client = None
    if all(map(nonblank, [*scope.values(), endpoint, token_file])):
        try:
            client = MCPAdapter(MCPClient(StreamableHTTPTransport(endpoint, Path(token_file))))
        except (MCPError, ValueError):
            pass
    gateway = create_gateway(home, scope, introduction, client,
                             machine_name=setting("machine_name", "MAYHEM_MACHINE_NAME"))
    tools = HermesToolsSurface(partial(gateway.submit, "tools"), ctx=ctx, remember_cwd=gateway.host_state.remember_cwd)
    ink = create_ink_surface(gateway, ctx)
    discord_route = ctx.get_config("discord_route", None)
    discord = None
    if discord_route is not None:
        from .surface.discord.surface import discord_settings

        discord = create_discord_surface(gateway, discord_settings(ctx, discord_route))
        discord.register(ctx)
        if client:
            register_discord_chat(ctx, discord, gateway, tools)
    else:
        ink.register(ctx)

    # Hermes checks the manifest against registration even without a configured route.
    def observe(**kwargs):
        if discord is not None and client:
            discord.turns.observe(**kwargs)

    def admit(**kwargs):
        if discord is not None and client:
            discord.turns.admit(**kwargs)

    def reset(**kwargs):
        if discord is not None:
            discord.reset(**kwargs)

    ctx.register_hook("pre_gateway_dispatch", observe)
    ctx.register_hook("post_gateway_admission", admit)
    ctx.register_hook("on_session_reset", reset)

    if client and ctx.get_config("auto_receive", True) is True:
        _configure_receive(ctx, gateway, ink)
    def opened(session_id=None, platform=None, reason=None, **_kwargs):
        if platform != "tui" or not nonblank(session_id):
            return
        from gateway.session_context import bound_session_key

        key = bound_session_key() or None
        if discord is None:
            ink.opened(session_id, key)
        if client:
            gateway.open_ink(session_id, key, resume=reason == "resume")

    if client or discord is None:
        ctx.register_hook("on_session_open", opened)
    if discord_route is not None:
        if client:
            # A configured Discord route can coexist with an enrolled local Ink session.
            def for_open_tui(callback):
                def run(session_id=None, **_kwargs):
                    if gateway.is_ink_open(session_id):
                        return callback(session_id)
                return run

            ctx.register_hook("pre_llm_call", for_open_tui(gateway.before_model))
            ctx.register_hook("on_session_end", for_open_tui(gateway.end_turn))
            ctx.register_hook("on_session_finalize", for_open_tui(gateway.finalize))
            ctx.on_unload(gateway.unload)
        return
    tools.register(ctx)
    ctx.register_hook("on_session_start", gateway.begin)
    ctx.register_hook("pre_llm_call", gateway.before_model)
    ctx.register_hook("on_session_end", gateway.end_turn)
    ctx.register_hook("on_session_finalize", gateway.finalize)
    ctx.on_unload(gateway.unload)
