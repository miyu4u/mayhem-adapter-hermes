# Changelog

## Unreleased

## 0.2.0 - 2026-12-19

### Changed

- **Upgrade note: Incoming messages no longer start turns automatically in new or empty Ink conversations.** To use Hermes public APIs wherever possible, the adapter now starts automatic turns only when the `on_session_open` hook reports `reason="resume"`.
  - In a new or empty conversation, use the `inbox` action of the `mayhem` tool to read messages manually.
  - For [automatic turns](README.md#receiving-messages-in-ink), enable message injection and reopen a conversation with history in a window with a live session key.
- Ink sessions without a live window key remain discoverable and support manual inbox reads.
- The adapter now uses Hermes public APIs for session metadata, recipient selection, and command progress. It still reads `state.db` directly in read-only mode to import older questions and verify delivery receipts.

### Added

- `/mayhem send` opens a native recipient picker. `/mayhem select` opens it for the current results. Numbered selection and direct sends still work.
- `/mayhem connections` shows the current turn client, the number of viewers in this session, and the total number of gateway connections across profiles.
- `/mayhem history` and `/mayhem reconnect` now show progress while waiting for a response.
- `/mayhem history` retains incoming questions across restarts, even when the Hermes transcript is offline. On upgrade, the adapter imports older questions and corrects ownership when the transcript identifies a single recipient.
- `/mayhem list-cwd` and session registration use the last known working directory when Hermes storage is unavailable.

### Fixed

- Ambiguous or malformed card and topic-read records no longer count as proof of delivery.
- The plugin registers the Discord hooks declared in its manifest even when no Discord route is configured.

### Compatibility

- The minimum Hermes Agent version remains **0.23.5**. The plugin and Discord integration were tested with **1.0.7**.
- Discord profiles require the Hermes `discord` extra. See [Plugin checks](docs/testing.md#plugin-checks) for upgrade verification.

## 0.1.0 - 2026-12-09

- Initial release.