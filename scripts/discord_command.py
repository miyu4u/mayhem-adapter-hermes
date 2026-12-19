"""Manage the installed Mayhem command in its configured Discord guild."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class RegistrationError(Exception):
    pass


def snowflake(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[1-9]\d{0,19}", value, re.ASCII)) and int(value) < 2**64


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def discord_api(token):
    client = build_opener(ProxyHandler({}), NoRedirect())

    def request(method, path, body=None):
        req = Request("https://discord.com/api/v10" + path, method=method,
                      data=None if body is None else json.dumps(body).encode(),
                      headers={"Authorization": "Bot " + token, "Content-Type": "application/json",
                               "User-Agent": "DiscordBot (https://github.com/miyu4u/mayhem, 0.1)"})
        try:
            with client.open(req, timeout=15) as response:
                return json.load(response)
        except HTTPError as exc:
            raise RegistrationError(f"Discord {method} returned HTTP {exc.code}; no retry performed") from None
    return request


def matches(actual, desired):
    """Discord omits optional false/empty defaults and adds server-managed fields."""
    if isinstance(desired, list):
        return isinstance(actual, list) and len(actual) == len(desired) and all(
            matches(a, b) for a, b in zip(actual, desired))
    if isinstance(desired, dict):
        if not isinstance(actual, dict):
            return False
        for key in ("options", "choices", "required", "autocomplete", "default_member_permissions"):
            if key not in desired and actual.get(key) not in (None, False, []):
                return False
        return all(matches(actual.get(k, v if v in (None, False, []) else None), v)
                   for k, v in desired.items())
    return actual == desired


def sync_command(api, guild, schema, owner, *, check_only=False, save_pending=None):
    if not snowflake(guild) or schema.get("name") != "mayhem" or schema.get("type", 1) != 1 or not schema.get("options"):
        raise RegistrationError("Expected a configured guild and native /mayhem subcommands")
    app = api("GET", "/oauth2/applications/@me")
    aid = app["id"]
    if not snowflake(aid) or app.get("interactions_endpoint_url"):
        raise RegistrationError("This application does not receive Gateway interactions")
    root = f"/applications/{aid}"
    path = f"{root}/guilds/{guild}/commands"
    if any(c["name"] == "mayhem" for c in api("GET", root + "/commands")):
        raise RegistrationError("A global command has this name; left untouched")
    prior = [c for c in api("GET", path) if c["name"] == "mayhem"]
    if len(prior) > 1:
        raise RegistrationError("Multiple guild commands have this name")
    scope = {"application_id": aid, "guild_id": guild}
    pending = {**scope, "pending_create": hashlib.sha256(
        json.dumps(schema, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}
    recovering = owner == pending
    if owner is not None and not recovering and (
            not isinstance(owner, dict) or set(owner) != {*scope, "command_id"}
            or any(owner[key] != value for key, value in scope.items())
            or not snowflake(owner["command_id"])):
        raise RegistrationError("Local registration state differs from the configured guild or command schema")
    if prior:
        cid = prior[0]["id"]
        if not snowflake(cid):
            raise RegistrationError("Guild command has an invalid ID")
        if recovering and matches(prior[0], schema):
            if check_only:
                return "needs-recovery", None
            status = "recovered"
        elif owner != {**scope, "command_id": cid}:
            raise RegistrationError("Guild command is not the locally owned ID or does not match the pending create")
        elif matches(prior[0], schema):
            status = "verified"
        elif check_only:
            return "needs-update", None
        else:
            result = api("PATCH", path + "/" + cid, {k: v for k, v in schema.items() if k != "type"})
            if result.get("id") != cid:
                raise RegistrationError("Edit returned a different command ID")
            status = "updated"
    elif check_only:
        return ("registration-pending" if recovering else "not-registered"), None
    else:
        if not recovering and save_pending is not None:
            # Persist the exact guild and schema before POST can create a command.
            save_pending(pending)
        cid = api("POST", path, schema)["id"]
        if not snowflake(cid):
            raise RegistrationError("Create returned an invalid command ID")
        status = "created"
    actual = api("GET", path + "/" + cid)
    if (actual.get("id"), actual.get("application_id"), actual.get("guild_id")) != (cid, aid, guild) or not matches(actual, schema):
        raise RegistrationError("Discord read-back differs; ownership receipt not written")
    return status, {"application_id": aid, "guild_id": guild, "command_id": cid}



def write_receipt(receipt, state):
    staged = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=receipt.parent, delete=False) as file:
            staged = Path(file.name)
            json.dump(state, file)
            file.flush()
            os.fsync(file.fileno())
        os.replace(staged, receipt)
    finally:
        if staged is not None:
            staged.unlink(missing_ok=True)


def run_registration(api, guild, schema, receipt, *, check_only=False):
    def read():
        if receipt.is_symlink():
            raise RegistrationError("Refusing symlink ownership receipt")
        return json.loads(receipt.read_text()) if receipt.exists() else None

    if check_only:
        return sync_command(api, guild, schema, read(), check_only=True)

    receipt.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock_path = receipt.with_suffix(".lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        owner = read()
        status, confirmed = sync_command(api, guild, schema, owner,
                                         save_pending=lambda state: write_receipt(receipt, state))
        if confirmed != owner:
            write_receipt(receipt, confirmed)
        return status, confirmed

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("register", "status"),
                        help="register this guild's command, or read its registration status")
    args = parser.parse_args(argv)
    from hermes_yaml import safe_load
    from dotenv import dotenv_values
    from hermes_cli.profiles import get_active_profile_name, profile_matches_home
    home = Path(os.environ["HERMES_HOME"]).resolve(strict=True)
    plugins = safe_load((home / "config.yaml").read_text())["plugins"]
    route = plugins["entries"]["mayhem"]["settings"]["discord_route"]
    if (route["hermes_profile"] != get_active_profile_name() or not profile_matches_home(route["hermes_profile"], home)
            or "mayhem" not in plugins["enabled"] or "mayhem" in plugins.get("disabled", [])):
        raise RegistrationError("Expected an enabled Discord route in this Hermes profile")
    sys.path.insert(0, str(home / "plugins"))
    from mayhem.surface.discord.commands import command_schema
    token = dotenv_values(home / ".env", interpolate=False).get("DISCORD_BOT_TOKEN")
    if not token:
        raise RegistrationError("Configured Hermes profile has no Discord bot credential")
    receipt = home / "mayhem" / "discord-command.json"
    status, confirmed = run_registration(discord_api(token), route["guild_id"], command_schema(), receipt,
                                         check_only=args.action == "status")
    print(f"/mayhem: {status}" + (f" (ID {confirmed['command_id']})" if confirmed else ""))
    return 0 if confirmed else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RegistrationError, KeyError, ValueError, OSError) as error:
        sys.exit(f"Mayhem registration failed: {error}")
