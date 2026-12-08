from importlib.util import find_spec, module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

APP = Path(__file__).resolve().parents[2]
spec = spec_from_file_location("discord_command", APP / "scripts/discord_command.py")
cli = module_from_spec(spec)
spec.loader.exec_module(cli)
RegistrationError, sync_command = cli.RegistrationError, cli.sync_command


SCHEMA = {"name": "mayhem", "type": 1, "description": "Mayhem", "options": [
    {"name": "history", "description": "History", "type": 1, "options": []}]}
OWNER = {"application_id": "101", "guild_id": "202", "command_id": "303"}
PATH = "/applications/101/guilds/202/commands"


class Discord:
    def __init__(self, existing=None, global_commands=()):
        self.command = existing
        self.global_commands = global_commands
        self.writes = []

    def response(self):
        return {**self.command, "id": "303", "application_id": "101", "guild_id": "202"}

    def __call__(self, method, path, body=None):
        if method == "GET":
            if path == "/oauth2/applications/@me":
                return {"id": "101"}
            if path == "/applications/101/commands":
                return self.global_commands
            if path == PATH:
                return [{"name": "other", "id": "404"}] + ([self.response()] if self.command else [])
            if path == PATH + "/303":
                return self.response()
        if (method, path) in (("POST", PATH), ("PATCH", PATH + "/303")):
            self.writes.append((method, path))
            self.command = {"type": 1, **body}
            return self.response()
        raise AssertionError((method, path))


class RegistrationTests(unittest.TestCase):
    @unittest.skipUnless(find_spec("hermes_cli"), "run with the installed Hermes interpreter")
    def test_register_and_status_use_the_configured_profile_home(self):
        with TemporaryDirectory() as temp, patch.object(sys, "path", list(sys.path)):
            root = Path(temp) / ".hermes"
            for name, home in (("default", root), ("team", root / "profiles/team")):
                with self.subTest(profile=name), patch.dict(os.environ, {"HOME": temp, "HERMES_HOME": str(home)}, clear=True):
                    shutil.copytree(APP / "src/mayhem_interconnect_adapter_hermes", home / "plugins/mayhem")
                    (home / ".env").write_text("DISCORD_BOT_TOKEN=fixture\n")
                    route = {"hermes_profile": name, "guild_id": "202"}
                    config = {"plugins": {"enabled": ["mayhem"], "entries": {"mayhem": {"settings": {"discord_route": route}}}}}
                    (home / "config.yaml").write_text(json.dumps(config))
                    api = Discord()
                    with patch.object(cli, "discord_api", return_value=api):
                        self.assertEqual(cli.main(["register"]), 0)
                        self.assertEqual(cli.main(["status"]), 0)
                    self.assertEqual(json.loads((home / "mayhem/discord-command.json").read_text()), OWNER)
                    self.assertEqual(api.writes, [("POST", PATH)])
                    route["hermes_profile"] = "team" if name == "default" else "default"
                    (home / "config.yaml").write_text(json.dumps(config))
                    with patch.object(cli, "discord_api") as connect, self.assertRaises(RegistrationError):
                        cli.main(["register"])
                    connect.assert_not_called()

    def test_lost_create_response_and_readback_resume_without_another_write(self):
        for failure in ("POST", "GET"):
            with self.subTest(failure=failure), TemporaryDirectory() as tmp:
                receipt = Path(tmp) / "mayhem/discord-command.json"
                server = Discord()

                def interrupted(method, path, body=None):
                    result = server(method, path, body)
                    if (method, path) == (failure, PATH if failure == "POST" else PATH + "/303"):
                        raise TimeoutError("response lost")
                    return result

                with self.assertRaises(TimeoutError):
                    cli.run_registration(interrupted, "202", SCHEMA, receipt)
                pending = receipt.read_bytes()
                self.assertEqual(cli.run_registration(server, "202", SCHEMA, receipt, check_only=True),
                                 ("needs-recovery", None))
                self.assertEqual(receipt.read_bytes(), pending)
                self.assertEqual(cli.run_registration(server, "202", SCHEMA, receipt), ("recovered", OWNER))
                self.assertEqual(cli.run_registration(server, "202", SCHEMA, receipt), ("verified", OWNER))
                self.assertEqual(json.loads(receipt.read_text()), OWNER)
                self.assertEqual(server.writes, [("POST", PATH)])

    def test_pending_create_does_not_take_over_an_unrelated_command(self):
        with TemporaryDirectory() as tmp:
            receipt = Path(tmp) / "discord-command.json"
            server = Discord()

            def interrupted(method, path, body=None):
                if method == "POST":
                    raise TimeoutError("request lost before delivery")
                return server(method, path, body)

            with self.assertRaises(TimeoutError):
                cli.run_registration(interrupted, "202", SCHEMA, receipt)
            pending = receipt.read_bytes()
            self.assertEqual(cli.run_registration(server, "202", SCHEMA, receipt, check_only=True),
                             ("registration-pending", None))
            server.command = {**SCHEMA, "description": "Another guild command"}
            with self.assertRaises(RegistrationError):
                cli.run_registration(server, "202", SCHEMA, receipt)
            self.assertEqual(receipt.read_bytes(), pending)
            self.assertEqual(server.writes, [])
            server.command = None
            self.assertEqual(cli.run_registration(server, "202", SCHEMA, receipt), ("created", OWNER))

    def test_lost_patch_response_verifies_the_owned_id_on_retry(self):
        with TemporaryDirectory() as tmp:
            receipt = Path(tmp) / "discord-command.json"
            server = Discord()
            cli.run_registration(server, "202", SCHEMA, receipt)
            changed = {**SCHEMA, "description": "Updated Mayhem"}

            def interrupted(method, path, body=None):
                result = server(method, path, body)
                if method == "PATCH":
                    raise TimeoutError("response lost")
                return result

            with self.assertRaises(TimeoutError):
                cli.run_registration(interrupted, "202", changed, receipt)
            self.assertEqual(cli.run_registration(server, "202", changed, receipt), ("verified", OWNER))
            self.assertEqual(server.writes,
                             [("POST", PATH), ("PATCH", PATH + "/303")])

    def test_single_guild_create_and_idempotent_readback(self):
        api = Discord()
        self.assertEqual(sync_command(api, "202", SCHEMA, None), ("created", OWNER))
        self.assertEqual(sync_command(api, "202", SCHEMA, OWNER), ("verified", OWNER))
        self.assertEqual(api.writes, [("POST", PATH)])

    def test_update_only_owned_id(self):
        api = Discord({**SCHEMA, "description": "old"})
        self.assertEqual(sync_command(api, "202", SCHEMA, OWNER), ("updated", OWNER))
        self.assertEqual(api.writes, [("PATCH", PATH + "/303")])

    def test_deleted_owned_command_is_recreated_in_same_guild(self):
        api = Discord()
        old_receipt = {**OWNER, "command_id": "1000"}
        self.assertEqual(sync_command(api, "202", SCHEMA, old_receipt), ("created", OWNER))
        self.assertEqual(api.writes, [("POST", PATH)])

    def test_status_reads_without_writing(self):
        for current, owner, expected in ((None, None, ("not-registered", None)),
                                         (None, OWNER, ("not-registered", None)),
                                         ({**SCHEMA, "description": "old"}, OWNER, ("needs-update", None)),
                                         (SCHEMA, OWNER, ("verified", OWNER))):
            api = Discord(current)
            self.assertEqual(sync_command(api, "202", SCHEMA, owner, check_only=True), expected)
            self.assertEqual(api.writes, [])

    def test_global_collision_or_unowned_id_never_modified(self):
        for api, owner in ((Discord(global_commands=[SCHEMA]), None), (Discord(SCHEMA), None),
                           (Discord(SCHEMA), {**OWNER, "command_id": "99"}),
                           (Discord(), {**OWNER, "application_id": "404"}),
                           (Discord(), {**OWNER, "guild_id": "404"})):
            with self.subTest(owner=owner), self.assertRaises(RegistrationError):
                sync_command(api, "202", SCHEMA, owner)
            self.assertEqual(api.writes, [])

    def test_no_receipt_if_server_readback_disagrees(self):
        api = Discord()
        def changed(method, path, body=None):
            result = api(method, path, body)
            if (method, path) == ("GET", PATH + "/303"):
                result["options"] = []
            return result
        with self.assertRaises(RegistrationError):
            sync_command(changed, "202", SCHEMA, None)
        self.assertEqual(api.writes, [("POST", PATH)])
