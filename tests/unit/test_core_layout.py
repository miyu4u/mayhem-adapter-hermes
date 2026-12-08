"""Check fixture discovery in the product tree and from an explicit path."""

import importlib.util
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "core_layout", Path(__file__).resolve().parents[2] / "tests/e2e/core_layout.py"
)
core_layout = importlib.util.module_from_spec(spec)
spec.loader.exec_module(core_layout)


class CoreLayoutTests(unittest.TestCase):
    def test_recursive_checkout_and_explicit_override(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            adapter = root / "packages/mayhem-adapter-hermes"
            fixtures = root / "packages/mayhem-server/app/tests/e2e"
            fixtures.mkdir(parents=True)
            with patch.object(core_layout, "__file__", str(adapter / "tests/e2e/core_layout.py")):
                with patch.dict(os.environ, {}, clear=True):
                    self.assertEqual(core_layout.core_fixtures(), fixtures)
                    self.assertEqual(core_layout.core_build_dir(fixtures), root / "packages/mayhem-server/target/debug")
                with patch.dict(os.environ, {"MAYHEM_CORE_E2E": str(root / "custom")}):
                    self.assertEqual(core_layout.core_fixtures(), root / "custom")
