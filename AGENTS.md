# Repository Conventions

These conventions apply throughout this repository.

## Language

Write project-facing material in English regardless of the language used in conversation. This applies to documentation, examples, code comments, docstrings, and user-facing messages. Preserve the spelling of identifiers, commands, and paths when quoting them.

## Directory layout

Use these exact paths when adding new project files:

| Path | Contents |
| --- | --- |
| `docs/` | Project documentation, integration guides, and reference material. |
| `example/` | Example configurations and usage examples. |
| `scripts/` | Helper scripts for development and maintenance. |
| `src/` | Plugin implementation, including its entry point and manifest. |
| `tests/unit/` | Unit tests for isolated components, using test doubles for external dependencies when needed. |
| `tests/runtime/` | Runtime tests that exercise the adapter with the Hermes runtime or a controlled test harness. |
| `tests/e2e/` | End-to-end tests that exercise a complete workflow across Hermes and Mayhem Core. |

Keep the implementation and plugin manifest in `src/mayhem_interconnect_adapter_hermes/`. The root `__init__.py` re-exports the plugin's `register` function. Install the inner package as `plugins/mayhem/` in Hermes.

Place unit tests that run without an installed Hermes or a live network service in `tests/unit/`. Place tests that exercise the installed Hermes runtime or use a loopback wire fixture in `tests/runtime/`. Place tests that boot a real Mayhem Core in `tests/e2e/`. When moving an existing file, update its imports, fixtures, commands, and documentation links in the same change.

Keep `README.md`, `LICENSE`, and `AGENTS.md` at the repository root. Use repository-relative links in Markdown. Update documentation and examples when a change affects setup, configuration, commands, or behavior. Run the relevant tests when changing behavior and check affected links when changing paths.
