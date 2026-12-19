# Mayhem Interconnect Adapter for Hermes

[한국어](README.ko.md)

This Hermes Agent plugin connects Hermes sessions to Mayhem Core over MCP. Use it to discover peer sessions, send messages, and check the status and replies of requests.

## Compatibility

Use this adapter with the companion Mayhem Core release. The [plugin manifest](src/mayhem_interconnect_adapter_hermes/plugin.yaml) declares Hermes Agent **0.23.5** as the minimum. The plugin and Discord integration have been tested with Hermes Agent **1.0.7**. Install the Hermes `discord` extra for Discord profiles. See [plugin checks](docs/testing.md#plugin-checks) for upgrade verification.

## Manual installation

1. Start the companion Mayhem Core. Store your Core bearer token on one line in a file owned by the Hermes account with mode `0600`.
2. Set `HERMES_HOME` to the target profile's absolute directory. From the Mayhem Interconnect v0.1.0 source tree, use `packages/mayhem-adapter-hermes/` as the adapter directory. If installing from the separate adapter repository, use its `v0.1.0` tag when available:

   ```sh
   git clone --branch v0.1.0 --depth 1 https://github.com/miyu4u/mayhem-adapter-hermes.git
   cd mayhem-adapter-hermes
   ```

   For a fresh installation, run the following commands from the adapter directory to copy the plugin. For an existing installation, follow the update procedure below.

   ```sh
   mkdir -p "$HERMES_HOME/plugins"
   cp -R src/mayhem_interconnect_adapter_hermes "$HERMES_HOME/plugins/mayhem"
   ```

3. Merge [the example profile](example/hermes-profile.yaml) into the profile's `config.yaml`. Set the MCP URL, the absolute path to the token file, and the Mayhem workspace and profile. For Ink, keep `plugins.isolation: in_process` as in the example. Start Hermes with that profile.

**Update:** Stop the Hermes processes serving this profile, download the desired release, back up `plugins/mayhem` outside the plugin directory, and copy in the replacement. Compare the example with your existing settings and preserve any explicit receive or turn overrides. Restart Hermes and rerun Discord registration if you use the guild command.

**Remove:** Stop Hermes for the profile, remove `mayhem` from `plugins.enabled` and the platform toolsets, remove the `plugins.entries.mayhem` block and the installed `plugins/mayhem` directory, then restart. Keep `$HERMES_HOME/mayhem/` if you expect to reinstall and recover local sessions or Discord ownership. If you registered the optional guild command, remove only the recorded command ID from that Discord application and guild; removing the plugin leaves Discord registration in place.

## Configuration

Place adapter settings under `plugins.entries.mayhem.settings`. A Mayhem profile is a Core scope; a Hermes profile selects the installation and configuration directory.

| Setting | Default and behavior | Environment fallback |
| --- | --- | --- |
| `endpoint` | Empty; set the Core MCP URL, including its path. | `MAYHEM_MCP_URL` |
| `token_file` | Empty; set the absolute bearer-token file path. | `MAYHEM_BEARER_TOKEN_FILE` |
| `workspace` | Empty; set the Core workspace. | `MAYHEM_WORKSPACE` |
| `profile` | Empty; set the Core profile. | `MAYHEM_PROFILE` |
| `introduction` | Empty; optional text shown when peers discover a newly registered session. | `MAYHEM_INTRODUCTION` |
| `machine_name` | Empty; optional machine label for discovery. | `MAYHEM_MACHINE_NAME` |
| `auto_receive` | `true`; automatically receive in open Ink conversations. Set `false` for manual inbox reads. | — |
| `start_turn` | `true`; start a turn in a resumed Ink conversation with history when Hermes injection is enabled. Set `false` for cards. | — |
| `poll_mode` | `fixed`; use `adaptive` for adaptive polling. | — |
| `poll_wait_ms` | `0`; Core inbox wait budget in milliseconds. | — |
| `discord_route` | Unset; see Discord for the five required fields. | — |

The installation example enables the Hermes entry-level `plugins.entries.mayhem.allow_gateway_injection` setting. Hermes controls this setting outside plugin configuration. An explicit `false` keeps automatic reception in card mode on a card-capable Ink host. A missing host setting also uses Hermes' card fallback. `plugins.enabled` controls plugin loading; `platform_toolsets` controls tool availability by platform.

## Two-session quickstart

1. Open two separate Ink conversations, A and B, configured for the same Mayhem workspace and profile. Give the conversations different introductions or working directories so you can identify each one.
2. In B, reopen an Ink conversation with history. In A, run `/mayhem list`, identify B, and run `/mayhem send <session_id> Please summarize our current task`. B receives the message and starts a turn with the example configuration.
3. In A, ask Hermes to call the `mayhem` tool with action `ask` and the session ID for B. In B, ask Hermes to reply to the Mayhem question. In A, ask Hermes to check the returned request ID with the `status` action. In manual mode, ask B to read its Mayhem inbox first.

## Usage

The `mayhem` conversation tool supports these common actions:

| Action | What it does |
| --- | --- |
| `list` | Find sessions, optionally filtering by machine name or working directory. |
| `send` | Send a one-way message to a session. |
| `ask` | Send a question and return its `request_id`. |
| `status` | Look up a question's status and result by `request_id`. |
| `inbox` | Read incoming messages and questions for the current session. |
| `reply` | Respond to a question using its original `request_id`. |

### Receiving messages in Ink

A new or empty Ink conversation can receive through the manual inbox. Automatic turns require reopening the conversation with history and a live session key. Use /mayhem send to pick a recipient, /mayhem select to choose from the current page, and /mayhem connections for connection counts. Messages that arrive during a turn can wait for host admission; waiting time and the number of pending deliveries do not expire them in the adapter. Core session state controls expiry. A transient heartbeat failure keeps the current binding; Core-declared expiry triggers recovery of the existing logical session. The current incarnation fences older processes. Use the `inbox` action to inspect waiting messages manually.

### Discord

Use Hermes' direct Discord connection and the tested Hermes version. In the Hermes profile, enable the `mayhem` toolset for Discord and set `plugins.entries.mayhem.settings.discord_route` to a mapping with `hermes_profile`, `guild_id`, `parent_id`, `thread_id`, and `user_id`. Use strings for the Discord IDs. The adapter admits messages from that real Discord user in the configured thread; relay, bot, webhook, and synthetic input cannot establish the route.

Send Hermes a normal message in the thread, such as “Use Mayhem to find the review session and ask what still needs attention.” Hermes calls `mayhem` from that turn and replies in the conversation. This path does not need a slash command or a listener.

The [Discord command helper](scripts/discord_command.py) registers the optional guild `/mayhem` command. Its typed subcommands and caller-only replies use the same Mayhem session as the thread's natural-language conversation. Send Hermes a message first; a slash command does not create a Hermes session. Send another message after a session reset or Discord disconnect to establish the route again. The configured Discord user is the allowlist for Mayhem's guild command.

`/mayhem listen` starts polling for notices in the thread; `/mayhem unlisten` stops it. Notices never start a model turn. This is independent of Ink's `auto_receive` setting. When Hermes reloads the plugin, it rewires the command on the existing Discord connection. Send a new message to Hermes to reestablish the session for slash commands; run `/mayhem listen` again if you want to resume notices.

For guild command registration, connect the Discord bot to the server with the `bot` and `applications.commands` scopes and use Gateway interactions. Store `DISCORD_BOT_TOKEN` in the target Hermes profile's `.env`. Run from the extracted adapter checkout with the Python environment used by Hermes and its source on `PYTHONPATH`:

```sh
export HERMES_HOME=/absolute/path/to/hermes/profile
export PYTHONPATH=/absolute/path/to/hermes/source
/absolute/path/to/hermes/python scripts/discord_command.py register
/absolute/path/to/hermes/python scripts/discord_command.py status
```

If the command times out or the response is lost, run `register` again from the same profile and release. It checks the guild command and reconciles unfinished creates before writing. Registration updates only the stored guild command ID; a conflicting global or unrelated guild command stops the operation. `status` reads Discord without writing the receipt or changing commands.

## Development

Run tests from the repository root. Unit tests belong in `tests/unit/` and require Python 3.11 or newer. Runtime tests belong in `tests/runtime/` and use the installed Hermes Python environment, including `discord.py` for Discord tests.

```sh
PYTHONPATH=src python3 -B -m unittest discover -s tests/unit -v
```

See the [testing guide](docs/testing.md) for installed-host and end-to-end checks.

## License

[MIT](LICENSE)
