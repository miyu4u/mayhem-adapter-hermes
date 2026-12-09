"""Discord command admission, presentation, and native thread delivery."""

import asyncio
import json
import logging
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from uuid import uuid4

import discord

from ...display import _text as escape_controls
from ...display import send_ids
from ..history import render_history
from ..interface import MayhemRequest, Submit
from ..messages import SEND_UNKNOWN, command_failure
from .commands import MayhemCommands
from .contracts import ROUTE_IDS, DiscordCommandReference, snowflake
from .turns import DiscordTurns

log = logging.getLogger(__name__)
_DENIED = "Mayhem command unavailable for this user, thread or application."
_NO_SESSION = "Send Hermes a message in this thread before using /mayhem."
_RETIRED_GROUP = "mayhem_interconnect_adapter_hermes.retired_profile"


@dataclass(frozen=True)
class PeerPage:
    owner: tuple
    connection: tuple
    ids: tuple
    cursor: str | None
    action: str
    filters: tuple


class DiscordSurface:
    def __init__(self, submit: Submit, *, settings, configured, receipt, claim, bind,
                 stop, fence, finish, session_cwd):
        self.submit = submit
        self.settings = settings
        self.configured = configured
        self.receipt = receipt
        self.claim = claim
        self.bind = bind
        self.stop = stop
        self.fence_receiver = fence
        self.finish_receiver = finish
        self.session_cwd = session_cwd
        self.guild = discord.Object(id=int(settings["guild_id"]))
        self.wiring = self.connection = self.active = self.page = self.owner = None
        self.disconnect_listener = None
        self.closed = False
        self.group = MayhemCommands(self.invoke)
        self.turns = DiscordTurns(settings, owns_guild=self.owns_guild, rotated=self.fence)

    def owns_guild(self, guild):
        connection = self.connection
        return connection is not None and connection[0].get_guild(guild.id) is guild

    def register(self, ctx):
        def wire(bot, adapter):
            self.wire_interactions(bot, adapter)

        # Hermes deduplicates factory names for a native client. Keep the name
        # stable within this activation, but let a replacement wire after unload.
        wire.__qualname__ = f"{wire.__qualname__}.{uuid4().hex}"
        ctx.register_platform_handler("discord", wire)
        ctx.register_hook("on_session_finalize", self.finalize)
        ctx.register_hook("on_session_reset", self.reset)
        ctx.on_unload(self.close)

    def wire_interactions(self, bot, _adapter):
        if self.closed:
            return
        self.detach()
        wiring = self.wiring = (bot, asyncio.get_running_loop())
        self.serial = asyncio.Lock()

        async def disconnected():
            if self.wiring is wiring:
                # A resumed WebSocket can reuse the same Bot instance. Lists
                # and active receivers belong to the previous connection.
                self.connection = (bot, asyncio.get_running_loop())
                self.turns.retire()
                self.fence()

        self.disconnect_listener = disconnected
        bot.add_listener(disconnected, "on_disconnect")
        self.connection = wiring
        # Unload can queue cleanup on this bot's loop. Replace only an explicitly
        # retired Mayhem group; its queued cleanup still checks object identity.
        existing = bot.tree.get_command("mayhem", guild=self.guild)
        if (existing is not None
                and existing.extras.get(_RETIRED_GROUP) == self.settings["hermes_profile"]):
            bot.tree.remove_command("mayhem", guild=self.guild)
        # A conflicting command does not disable the natural-language path.
        try:
            bot.tree.add_command(self.group, guild=self.guild)
        except discord.app_commands.CommandAlreadyRegistered:
            log.warning("Mayhem guild /mayhem was not registered because the name is already in use.")
            return
        self.group.extras.pop(_RETIRED_GROUP, None)
        log.info("Mayhem guild /mayhem attached to the local Discord command tree.")

    def fence(self):
        self.active = self.owner = self.page = None
        self.fence_receiver()

    def detach(self):
        previous = self.wiring
        self.wiring = self.connection = None
        listener, self.disconnect_listener = self.disconnect_listener, None
        self.turns.retire()
        self.fence()
        if previous:
            bot, loop = previous
            self.group.extras[_RETIRED_GROUP] = self.settings["hermes_profile"]

            def unwire():
                if listener:
                    bot.remove_listener(listener, "on_disconnect")
                if bot.tree.get_command("mayhem", guild=self.guild) is self.group:
                    bot.tree.remove_command("mayhem", guild=self.guild)

            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if loop is current:
                unwire()
            elif not loop.is_closed():
                loop.call_soon_threadsafe(unwire)

    def disarm(self):
        active, self.active = self.active, None
        if active:
            self.stop(active[0], active[2])

    def finalize(self, session_id=None, **_kwargs):
        if session_id and self.turns.retire(session_id):
            self.fence()

    def reset(self, old_session_id=None, **_kwargs):
        self.finalize(old_session_id)

    def close(self):
        self.closed = True
        self.detach()
        self.finish_receiver()

    async def invoke(self, interaction, action, **options):
        connection = self.connection
        # ACK before taking the command queue or touching config, SQLite or Core.
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with self.serial:
            try:
                result = await asyncio.to_thread(self._execute, connection, interaction, action, options)
            except Exception:  # noqa: BLE001 - the deferred interaction still needs a reply.
                log.warning("Mayhem Discord command unavailable.")
                result = f"Mayhem {action} unavailable."
            options = {"ephemeral": True, "allowed_mentions": discord.AllowedMentions.none(), "suppress_embeds": True}
            if len(result) > 2000:
                options["file"] = discord.File(BytesIO(result.encode()), filename="mayhem.txt")
                result = "Mayhem result attached."
            try:
                await interaction.followup.send(result, **options)
            except (discord.DiscordException, OSError):
                # Never let a number address a page the user may not have seen.
                if action in {"list", "list-cwd", "list-machine"} and self.connection is connection:
                    self.page = None
                raise

    def _admit(self, connection, interaction):
        cfg = self.settings
        if self.closed or connection is None or self.connection is not connection:
            return False
        if not isinstance(interaction, discord.Interaction):
            return False
        bot, _ = connection
        channel, actor, data = interaction.channel, interaction.user, interaction.data
        command_id = data.get("id") if isinstance(data, dict) else None
        if (interaction.type is not discord.InteractionType.application_command or interaction.client is not bot
                or not isinstance(data, dict) or not bot.is_ready()
                or bot.tree.get_command("mayhem", guild=self.guild) is not self.group
                or getattr(interaction.command, "root_parent", None) is not self.group or not bot.user or not bot.user.bot
                or interaction.application_id != bot.application_id or bot.user.id != interaction.application_id
                or not snowflake(str(interaction.id)) or data.get("name") != "mayhem" or data.get("type") != 1
                or not snowflake(command_id) or data.get("guild_id") != cfg["guild_id"]
                or str(interaction.guild_id) != cfg["guild_id"] or not isinstance(channel, discord.Thread)
                or str(channel.id) != cfg["thread_id"] or str(channel.parent_id) != cfg["parent_id"]
                or channel.guild.id != interaction.guild_id or channel.archived or channel.locked
                or not isinstance(actor, discord.Member) or actor.bot or str(actor.id) != cfg["user_id"]
                or actor.guild.id != interaction.guild_id):
            return False
        return self.receipt() == {"application_id": str(interaction.application_id), "guild_id": cfg["guild_id"],
                                  "command_id": command_id}

    def _execute(self, connection, interaction, action, options):
        if not self._admit(connection, interaction) or self.connection is not connection:
            return _DENIED
        if not self.configured:
            return "Mayhem is not configured."
        pin = self.turns.current()
        if pin is None:
            return _NO_SESSION

        def current():
            return not self.closed and self.connection is connection and self.turns.current() is pin

        iid = str(interaction.id)
        if not self.claim(str(interaction.application_id), iid):
            return "Mayhem already received this interaction; no action repeated."
        if not current():
            return _DENIED
        if action == "unlisten":
            self.disarm()
            return "Mayhem notifications stopped."
        target, text = options.get("to"), options.get("text")
        numbered = False
        if action == "send":
            if not isinstance(text, str) or not text.strip() or not isinstance(target, str) or not target.strip():
                return "Both a recipient and a nonblank message are required."
            numbered = target.isascii() and target.isdecimal()
            if numbered and self.page is None:
                return "No matching number in your last list. Use /mayhem list."
        native, key = pin.native, pin.key
        session = (native, key)
        if self.owner != session:
            self.disarm()
            self.page = None
            self.owner = session

        if action == "reconnect":
            self.disarm()
            self.page = None
            ref = DiscordCommandReference(key, None, current, connection)
            result = self.submit(MayhemRequest(action, {}, native, reference=ref))
            return self._command_failure(action, result.failure) if result.failure else result.payload
        if action == "send" and numbered and self.page is None:
            return "No matching number in your last list. Use /mayhem list."
        bound = self.bind(native, current)
        if bound.failure:
            return self._command_failure(action, bound.failure)
        binding = bound.payload
        if not current() or self.owner != session:
            return _DENIED
        if action == "listen":
            self.active = (native, key, connection)
            reference = DiscordCommandReference(key, binding, current, connection, self.post_thread)
            result = self.submit(MayhemRequest(action, {}, native, iid, reference))
            if result.failure:
                if self.connection is connection:
                    self.disarm()
                return self._command_failure(action, result.failure)
            return f"Mayhem listening. Recipient session: {result.payload}"
        reference = DiscordCommandReference(key, binding, current, connection)
        if action == "history":
            result = self.submit(MayhemRequest(action, {}, native, reference=reference))
            return self._command_failure(action, result.failure) if result.failure else render_history(result.payload)
        owner = (native, key, binding.session_id, binding.incarnation, interaction.user.id)
        page = self.page
        if page and (page.owner != owner or page.connection is not connection):
            page = self.page = None
        if action in {"list", "list-cwd", "list-machine"}:
            filters = {key: options[key] for key in ("machine_name", "cwd") if options.get(key) is not None}
            if any(not isinstance(value, str) or not value.strip() for value in filters.values()):
                return "Filters must not be blank."
            cursor = None
            if options["next_page"]:
                if not (page and page.cursor and page.action == action):
                    return "No matching next page. Start a new list."
                previous = dict(page.filters)
                if any(previous.get(key) != value for key, value in filters.items()):
                    return "Filters changed. Start a new list without next_page."
                filters = previous
                cursor = page.cursor
            elif action == "list-cwd" and "cwd" not in filters:
                cwd = self.session_cwd(native)
                if cwd:
                    filters["cwd"] = cwd
            args = dict(filters)
            if cursor:
                args["cursor"] = cursor
            self.page = None
            result = self.submit(MayhemRequest(action, args, native, reference=reference))
            if result.failure:
                return self._command_failure(action, result.failure)
            return self._list(result.payload, action == "list-machine", owner, connection, action, tuple(filters.items()))
        if action != "send":
            return f"Mayhem {action} unavailable."
        if numbered:
            if not page or len(target) > len(str(len(page.ids))) or not 1 <= int(target) <= len(page.ids):
                return "No matching number in your last list. Use /mayhem list."
            target = page.ids[int(target) - 1]
        # Core resolves an exact session key in this sender's workspace/profile.
        if not current() or self.owner != session:
            return _DENIED
        result = self.submit(MayhemRequest("send", {"recipient_session_id": target, "text": text},
                                          native, "discord:" + iid, reference))
        if result.failure:
            failure = result.failure
            if failure.code == "discord_route_changed":
                return _DENIED
            return SEND_UNKNOWN if failure.outcome_unknown else command_failure(failure.code, "send")
        ids = send_ids(result.payload)
        if ids is None:
            return SEND_UNKNOWN
        message, delivery = ids
        return (f"Send accepted by broker: {message}, delivery {delivery}. "
                "Delivery and processing are not yet confirmed.")

    @staticmethod
    def _command_failure(action, failure):
        if failure.code == "discord_route_changed":
            return _DENIED
        if failure.outcome_unknown:
            return f"Mayhem {action} unavailable."
        if failure.code == "invalid_input" and action == "list-cwd":
            return "No usable session cwd or invalid filter. Start /mayhem list-cwd with an explicit cwd."
        return command_failure(failure.code, action)

    def _list(self, result, by_machine, owner, connection, action, filters):
        groups = {}
        for item in result["items"]:
            peer = item["session_id"]
            if not isinstance(peer, str) or not peer:
                raise ValueError("invalid peer")
            machine = item.get("machine_name") if by_machine else None
            groups.setdefault(machine or None, []).append((peer, item.get("introduction"), item.get("machine_name"), item.get("cwd")))
        lines, ids = ["Mayhem peers:"], []
        for machine, peers in groups.items():
            if by_machine:
                lines.append("Machine: " + (self._label(machine) if machine else "Unspecified"))
            for peer, intro, peer_machine, cwd in peers:
                ids.append(peer)
                lines.append(f"{len(ids)}. {escape_controls(peer)} — {self._label(intro or '')}"
                             f" | machine_name: {self._label(peer_machine or '')} | cwd: {self._label(cwd or '')}")
        cursor = result.get("next_cursor")
        if cursor:
            lines.append("More peers: set next_page to true.")
        if not ids:
            lines.append("No peers found.")
        if self.connection is connection and self.owner == owner[:2]:
            self.page = PeerPage(owner, connection, tuple(ids), cursor, action, filters)
        return "\n".join(lines).replace("@", "＠").replace("<#", "＜#")

    @staticmethod
    def _label(value):
        # Preserve one displayed row per recipient, even with hostile peer metadata.
        return discord.utils.escape_markdown(json.dumps(escape_controls(value), ensure_ascii=False))

    def post_thread(self, text, nonce, lane):
        connection = lane.route.owner
        if self.connection is not connection or not connection:
            return None
        bot, loop = connection
        cfg = self.settings
        pin = self.turns.current()

        def ready():
            return (pin is not None and pin.native == lane.native and pin.key == lane.key
                    and self.turns.current() is pin and not self.closed and self.connection is connection and bot.is_ready()
                    and not lane.cancelled.is_set() and self.active == (lane.native, lane.key, connection))

        async def post():
            if not ready():
                return None
            # Sending to an archived thread can re-open it. Confirm its actual
            # state rather than relying on a cached THREAD_UPDATE.
            channel = await bot.fetch_channel(int(cfg["thread_id"]))
            if (not isinstance(channel, discord.Thread) or str(channel.id) != cfg["thread_id"]
                    or str(channel.parent_id) != cfg["parent_id"] or str(channel.guild.id) != cfg["guild_id"]
                    or channel.archived or channel.locked or not ready()):
                return None
            content = text.replace("@", "＠").replace("<#", "＜#")
            if len(content) > 2000:
                content = content[:1970] + "\n[truncated for Discord]"
            # Explicit flags override even a permissive per-client default. No reply
            # reference, embed unfurl, injection, transcript write or broker receipt.
            sent = await channel.send(content, allowed_mentions=discord.AllowedMentions.none(),
                                      suppress_embeds=True, silent=True, nonce=sha256(nonce.encode()).hexdigest()[:24])
            if sent.channel.id != channel.id or not snowflake(str(sent.id)):
                return None
            try:
                fetched = await channel.fetch_message(sent.id)
                verified = (fetched.id == sent.id and fetched.channel.id == channel.id
                            and fetched.author.id == bot.user.id and fetched.content == content)
            except (discord.DiscordException, OSError):
                verified = False
            return str(sent.id), verified

        if loop.is_closed() or not loop.is_running():
            return None
        coroutine = post()
        try:
            pending = asyncio.run_coroutine_threadsafe(coroutine, loop)
        except RuntimeError:
            coroutine.close()
            return None
        try:
            return pending.result(timeout=12)
        except TimeoutError:
            pending.cancel()
        except (discord.DiscordException, OSError):
            pass
        return None


def discord_settings(ctx, settings):
    if (not isinstance(settings, dict)
            or not all(snowflake(settings.get(k)) for k in ROUTE_IDS)
            or not settings.get("hermes_profile") or settings["hermes_profile"] != ctx.profile_name):
        raise ValueError("Mayhem Discord requires the configured profile, guild, parent, thread and user ID")
    return {key: settings[key] for key in ("hermes_profile", *ROUTE_IDS)}
