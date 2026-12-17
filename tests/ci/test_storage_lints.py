"""Verify the storage lint commands without building crates or starting databases."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/check-storage-lints.sh"
CARGO = """#!/usr/bin/env python3
import json, os, sys
with open(os.environ["CALLS"], "a") as log:
    print(json.dumps([os.getcwd(), *sys.argv[1:]]), file=log)
if os.environ.get("FAIL_FEATURE") in sys.argv:
    sys.exit(23)
"""


class StorageLints(unittest.TestCase):
    def check_run(self, args, expected, *, status=0, fail=None):
        with tempfile.TemporaryDirectory() as tmp:
            cargo = Path(tmp) / "cargo"
            cargo.write_text(CARGO)
            cargo.chmod(0o700)
            calls = Path(tmp) / "calls"
            calls.touch()
            env = {"HOME": tmp, "PATH": f"{tmp}:{os.defpath}", "CALLS": str(calls)}
            if fail:
                env["FAIL_FEATURE"] = f"asaroton/{fail}-pilot"
            result = subprocess.run([SCRIPT, *args], cwd=tmp, env=env, text=True, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, status, result.stderr)
            self.assertEqual([json.loads(line) for line in calls.read_text().splitlines()], [
                [str(ROOT), "clippy", "--locked", "-p", "asaroton-store", "-p", "asaroton",
                 "--features", f"asaroton/{pilot}-pilot", "--all-targets", "--", "-D", "warnings"]
                for pilot in expected
            ])

    def test_default_checks_each_pilot_separately(self):
        self.check_run([], ["sqlite", "mysql"])

    def test_single_pilot(self):
        for pilot in ("sqlite", "mysql"):
            with self.subTest(pilot=pilot):
                self.check_run([pilot], [pilot])

    def test_invalid_selection_stops_before_cargo(self):
        for args in ([""], ["SQLite"], ["postgres"], ["sqlite,mysql"], ["sqlite", "mysql"], ["mysql", ""]):
            with self.subTest(args=args):
                self.check_run(args, [], status=2)

    def test_first_failure_stops_the_run_and_preserves_its_status(self):
        self.check_run([], ["sqlite"], fail="sqlite", status=23)
        self.check_run([], ["sqlite", "mysql"], fail="mysql", status=23)


if __name__ == "__main__":
    unittest.main()
