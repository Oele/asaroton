"""Exercise Complement package selection without Docker or the shared lock."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/complement.sh"
FILTER = ["-p", "1", "-run", "^TestJoin$"]


class RetryPackage(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root = root
        self.env = {"HOME": str(root), "COMPLEMENT_DIR": str(root), "PATH": f"{root}:{os.defpath}"}
        self.lock = root / "lock"
        self.calls = root / "calls"
        self.script = root / "scripts/complement.sh"
        self.script.parent.mkdir()
        script = SCRIPT.read_text()
        lock = "/tmp/asaroton-complement-$(id -u).lock"
        self.assertIn(lock, script)
        self.script.write_text(script.replace(lock, "$HOME/lock"))
        skip = root / "tests/complement/expected-failures.txt"
        skip.parent.mkdir(parents=True)
        skip.write_text("TestExcluded/Sub  reason\n")
        for tool in ("flock", "docker", "go"):
            stub = root / tool
            output = 'printf "%s\\n" "$@"\n' if tool == "go" else ""
            stub.write_text(f'#!/bin/sh\necho {tool} >> "$HOME/calls"\n' + output)
            stub.chmod(0o700)

    def launch(self, **env):
        return subprocess.run(["bash", self.script, *FILTER], env={**self.env, **env},
                              text=True, capture_output=True, timeout=10)

    def check_package(self, expected, **env):
        self.calls.unlink(missing_ok=True)
        result = self.launch(**env)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls.read_text().splitlines()
        self.assertEqual(calls[0], "flock")
        self.assertIn("docker", calls)
        self.assertEqual(calls[-1], "go")
        self.assertEqual(result.stdout.splitlines()[1:], [
            "test", "-count=1", "-v", "-timeout", "90m", "-exec", f"'{self.root}/scripts/complement-test-exec.sh'",
            "-skip", "^TestExcluded$/^Sub$", expected, *FILTER,
        ])

    def test_default_and_empty_selection_keep_all_packages(self):
        self.check_package("./tests/...")
        self.check_package("./tests/...", ASAROTON_COMPLEMENT_RETRY_PACKAGE="", COMPLEMENT_ENABLE_DIRTY_RUNS="0")

    def test_fresh_retry_keeps_filters_and_runs_only_the_selected_package(self):
        for package in ("./tests", "./tests/msc1234", "./tests/sub_1/Test-2"):
            with self.subTest(package=package):
                self.check_package(package, ASAROTON_COMPLEMENT_RETRY_PACKAGE=package, COMPLEMENT_ENABLE_DIRTY_RUNS="0")

    def test_invalid_selection_or_dirty_run_stops_before_lock_and_docker(self):
        for package in ("/tests", "./tests/...", "./tests/", "./tests//a", "./tests/../a",
                        "./tests/*", "./tests/é", "./tests -v", "./tests\n", "-run"):
            with self.subTest(package=package):
                result = self.launch(ASAROTON_COMPLEMENT_RETRY_PACKAGE=package, COMPLEMENT_ENABLE_DIRTY_RUNS="0")
                self.assertEqual(result.returncode, 2, result.stderr)
        for env in ({}, {"COMPLEMENT_ENABLE_DIRTY_RUNS": "1"}):
            result = self.launch(ASAROTON_COMPLEMENT_RETRY_PACKAGE="./tests", **env)
            self.assertEqual(result.returncode, 2, result.stderr)
        self.assertFalse(self.lock.exists())
        self.assertFalse(self.calls.exists())


if __name__ == "__main__":
    unittest.main()
