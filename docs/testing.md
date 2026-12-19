# Testing the Hermes adapter

Run the commands from the repository root. Put `src/` on `PYTHONPATH` to import `mayhem_interconnect_adapter_hermes` from the checkout.

## Unit tests

Place isolated component tests in `tests/unit/`. These tests use Python 3.11 or newer and do not require an installed Hermes or a running Core.

```sh
PYTHONPATH=src python3 -B -m unittest discover -s tests/unit -v
```

## Plugin checks

Run these checks against the installable package, not the repository root:

```sh
hermes plugins doctor --ci src/mayhem_interconnect_adapter_hermes
hermes plugins validate src/mayhem_interconnect_adapter_hermes
```

Doctor should report no errors or warnings without a configured Discord route. The runtime tests also check warnings, which `--ci` alone does not reject.

On Hermes 1.0.7, `validate` flags private imports for isolation detection and `bound_session_key()`. Recheck these when upgrading Hermes. The adapter needs the current context's route without the environment fallback used by `session_key()`. Use `plugins.isolation: in_process` for automatic Ink routing and the native Discord client. Discord profiles require the Hermes `discord` extra.

## Runtime tests

Use a dedicated Hermes test environment with the `discord` extra. The provider wire tests also require `jsonschema` for Draft 2020-12 validation; it is not a plugin runtime dependency. For a managed installation, find the Hermes virtual environment at `packages.venv.environment` in its `facts.json`.

```sh
export MAYHEM_TEST_HERMES_SOURCE=/path/to/hermes/source
export MAYHEM_TEST_HERMES_PYTHON=/path/to/hermes/venv/bin/python
uv pip install --python "$MAYHEM_TEST_HERMES_PYTHON" 'jsonschema>=4.18,<5'
PYTHONPATH="src:$MAYHEM_TEST_HERMES_SOURCE" "$MAYHEM_TEST_HERMES_PYTHON" -B -m unittest discover -s tests/runtime -v
```

Use a source tree that includes `tests/fakes/platforms/discord_standin.py` for the Discord checks. These checks use temporary profiles and loopback fixtures. Some require macOS and `sandbox-exec`.

## End-to-end tests

Use the fixtures from a Mayhem checkout and build `mayhem-core`, `mayhem-migrations`, and `mayhem-adapter-stdio`. Put the executables in one directory and set `MAYHEM_BIN_DIR` to its absolute path. The resolver looks for `packages/mayhem-server/app/tests/e2e/` beside the adapter in a recursive checkout, or in the sibling `mayhem~~main` product checkout when using the workspace's standalone adapter checkout. Set `MAYHEM_CORE_E2E` to the absolute fixture directory for another layout.

The Core fixtures check that `MAYHEM_TEST_HERMES_PYTHON` resolves to the Python executable reported by `hermes --print-runtime-command`. Pass the virtual environment path from the runtime section.

With the installed-host variables from the runtime section set, run:

```sh
export MAYHEM_CORE_E2E=/path/to/mayhem/packages/mayhem-server/app/tests/e2e
export MAYHEM_BIN_DIR=/path/to/mayhem-binaries
PYTHONPATH="src:$MAYHEM_TEST_HERMES_SOURCE" "$MAYHEM_TEST_HERMES_PYTHON" -B -m unittest discover -s tests/e2e -v
```

Set `MAYHEM_TEST_FIRST_NATIVE=1` on macOS to enable the [native Ink checks](../tests/e2e/test_first_native.py). The [native turn test](../tests/e2e/test_turn_native.py) also requires `MAYHEM_TEST_CORE` and `MAYHEM_TEST_MIGRATION` set to the absolute paths of the Core and migrations binaries, alongside the installed-host settings.

To include the native macOS Hermes scenarios, run the same E2E command with these additional exports. The fixtures start their own Core and exercise Hermes against a fixture provider.

```sh
export MAYHEM_TEST_FIRST_NATIVE=1
export MAYHEM_TEST_CORE="$MAYHEM_BIN_DIR/mayhem-core"
export MAYHEM_TEST_MIGRATION="$MAYHEM_BIN_DIR/mayhem-migrations"
```
