"""Live route ownership and stale-handle fencing."""

import unittest
from dataclasses import FrozenInstanceError

from mayhem_interconnect_adapter_hermes.gateway.registry import SurfaceRegistry


class SurfaceRegistryTests(unittest.TestCase):
    def test_duplicate_open_preserves_handle_and_original_delivery(self):
        registry = SurfaceRegistry()
        delivery = object()
        owner = object()
        handle = registry.open("ink", "route", "session", binding=("id", 1),
                               owner=owner, deliver=delivery)
        duplicate = registry.open("ink", "route", "session", binding=("id", 1),
                                  owner=owner, deliver=object())
        self.assertIs(duplicate, handle)
        self.assertIs(handle.deliver, delivery)
        self.assertIs(registry.resolve(handle), handle)
        self.assertIs(registry.for_target("ink", "route"), handle)
        self.assertIs(registry.for_native("ink", "session"), handle)
        with self.assertRaises(FrozenInstanceError):
            handle.target = "other"

    def test_replacement_fences_old_handle(self):
        for change in ("binding", "owner", "native"):
            with self.subTest(change=change):
                registry = SurfaceRegistry()
                original = dict(binding=("id", 1), owner="first")
                old = registry.open("discord", "thread", "session", **original)
                options = dict(original)
                native = "session"
                if change == "binding":
                    options["binding"] = ("id", 2)
                elif change == "owner":
                    options["owner"] = "second"
                else:
                    native = "other"
                new = registry.open("discord", "thread", native, **options)
                self.assertIsNot(new, old)
                self.assertIsNone(registry.resolve(old))
                self.assertFalse(registry.retire(old))
                self.assertIs(registry.resolve(new), new)
                self.assertIs(registry.for_target("discord", "thread"), new)
                if change == "native":
                    self.assertIsNone(registry.for_native("discord", "session"))
                self.assertTrue(registry.retire(new))
                self.assertFalse(registry.retire(new))
                self.assertIsNone(registry.for_native("discord", native))

    def test_moving_native_and_replacing_target_retires_both_previous_routes(self):
        registry = SurfaceRegistry()
        old_native = registry.open("ink", "first", "session")
        old_target = registry.open("ink", "second", "other")
        other_kind = registry.open("discord", "first", "session")
        snapshot = registry.handles("ink")
        new = registry.open("ink", "second", "session")
        self.assertEqual(snapshot, (old_native, old_target))
        self.assertEqual(registry.handles("ink"), (new,))
        self.assertIsNone(registry.for_target("ink", "first"))
        self.assertIsNone(registry.for_native("ink", "other"))
        self.assertIs(registry.for_native("ink", "session"), new)
        self.assertIs(registry.for_target("ink", "second"), new)
        self.assertIs(registry.resolve(other_kind), other_kind)
        for old in (old_native, old_target):
            self.assertIsNone(registry.resolve(old))
            self.assertFalse(registry.retire(old))

    def test_retired_handle_cannot_retire_identical_reopened_route(self):
        registry = SurfaceRegistry()
        old = registry.open("ink", "route", "session")
        self.assertTrue(registry.retire(old))
        new = registry.open("ink", "route", "session")
        self.assertIsNot(old, new)
        self.assertIsNone(registry.resolve(old))
        self.assertFalse(registry.retire(old))
        self.assertIs(registry.resolve(new), new)
