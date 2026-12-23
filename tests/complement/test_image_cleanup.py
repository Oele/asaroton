"""Removal of Complement images of checkouts that are gone, without Docker or the shared lock."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/complement.sh"


class ImageCleanup(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="Run Tree.")))
        self.root = root
        self.env = {"HOME": str(root), "COMPLEMENT_DIR": str(root), "PATH": f"{root}:{os.defpath}"}
        self.calls = root / "calls"
        self.script = root / "scripts/complement.sh"
        self.script.parent.mkdir()
        script = SCRIPT.read_text()
        lock = "/tmp/asaroton-complement-$(id -u).lock"
        self.assertIn(lock, script)
        self.script.write_text(script.replace(lock, "$HOME/lock"))
        skip = root / "tests/complement/expected-failures.txt"
        skip.parent.mkdir(parents=True)
        skip.write_text("")
        stubs = {
            "flock": "",
            "go": "",
            "docker": '[ "$1" = images ] || exit 0\n[ -z "$DOCKER_IMAGES_FAIL" ] || exit 1\ncat "$HOME/tags"\n',
            "git": '[ -z "$GIT_FAIL" ] || exit 1\ncat "$HOME/worktrees"\n',
        }
        for tool, body in stubs.items():
            stub = root / tool
            stub.write_text(f'#!/bin/sh\necho "{tool} $*" >> "$HOME/calls"\n' + body)
            stub.chmod(0o700)
        # This run's checkout is the temporary directory: its tag is the lowercased name with
        # anything outside [a-z0-9_.-] turned into "-".
        self.own = root.name.lower().replace(" ", "-")
        (root / "worktrees").write_text(
            "worktree /home/u/src/asaroton\nHEAD 1\nbranch refs/heads/main\n\n"
            "worktree /home/u/src/asaroton-nightly\nHEAD 2\ndetached\n\n"
            "worktree /home/u/src/asaroton/target/worktrees/My Fix\nHEAD 3\nbranch refs/heads/fix\n\n")
        (root / "tags").write_text("\n".join(
            [self.own, "asaroton", "asaroton-nightly", "my-fix", "wt40", "deadlines432"]) + "\n")

    def run_script(self, **env):
        self.calls.unlink(missing_ok=True)
        result = subprocess.run(["bash", self.script, "-run", "^TestJoin$"], env={**self.env, **env},
                                text=True, capture_output=True, timeout=10)
        calls = self.calls.read_text().splitlines() if self.calls.exists() else []
        return result, calls

    def removed(self, calls):
        return [c.split(" ", 2)[2] for c in calls if c.startswith("docker rmi ")]

    def test_removes_only_the_tags_of_checkouts_that_are_gone(self):
        result, calls = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.removed(calls), ["complement-asaroton:wt40", "complement-asaroton:deadlines432"])
        self.assertEqual(calls[-1], f"go test -count=1 -v -timeout 90m -exec '{self.root}/scripts/complement-test-exec.sh' "
                                    "./tests/... -run ^TestJoin$")
        # The images go before the build cache is pruned, which they would otherwise hold.
        self.assertLess(calls.index("docker rmi complement-asaroton:deadlines432"),
                        next(i for i, c in enumerate(calls) if c.startswith("docker builder prune")))

    def test_removes_nothing_when_the_checkouts_cannot_be_listed(self):
        for env in ({"GIT_FAIL": "1"}, {}):
            with self.subTest(env=env):
                if not env:
                    (self.root / "worktrees").write_text("")
                result, calls = self.run_script(**env)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.removed(calls), [])
                self.assertTrue(calls[-1].startswith("go test"))

    def test_a_failing_image_list_does_not_stop_the_run(self):
        result, calls = self.run_script(DOCKER_IMAGES_FAIL="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.removed(calls), [])
        self.assertIn("removing images of old checkouts failed", result.stderr)
        self.assertTrue(calls[-1].startswith("go test"))

    def test_another_database_builds_the_pilot_image_under_its_own_tag(self):
        for database in ("sqlite", "mysql"):
            with self.subTest(database=database):
                (self.root / "tags").write_text("\n".join(
                    [self.own, self.own + ".sqlite", self.own + ".mysql", "my-fix.sqlite", "my-fix.mysql",
                     "wt40.sqlite", "wt41.mysql", "asaroton"]) + "\n")
                result, calls = self.run_script(COMPLEMENT_DATABASE=database)
                self.assertEqual(result.returncode, 0, result.stderr)
                build = next(c for c in calls if c.startswith("docker build"))
                self.assertIn(f"--build-arg ASAROTON_FEATURES={database}-pilot --build-arg ASAROTON_DATABASE={database}", build)
                self.assertIn(f"-t complement-asaroton:{self.own}.{database} ", build)
                # The images of a checkout that is still there stay; those of one that is gone go.
                self.assertEqual(self.removed(calls), ["complement-asaroton:wt40.sqlite", "complement-asaroton:wt41.mysql"])

    def test_postgres_builds_without_build_arguments(self):
        result, calls = self.run_script()
        build = next(c for c in calls if c.startswith("docker build"))
        self.assertNotIn("--build-arg", build)
        self.assertIn(f"-t complement-asaroton:{self.own} ", build)

    def test_an_unknown_database_stops_before_building(self):
        result, calls = self.run_script(COMPLEMENT_DATABASE="mariadb")
        self.assertEqual(result.returncode, 2)
        self.assertIn("COMPLEMENT_DATABASE must be postgres, sqlite or mysql", result.stderr)
        self.assertFalse([c for c in calls if c.startswith("docker build")])

    def test_another_image_name_leaves_complement_asaroton_alone(self):
        result, calls = self.run_script(IMAGE="example/other:tag")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.removed(calls), [])
        self.assertNotIn("git", [c.split(" ", 1)[0] for c in calls])


if __name__ == "__main__":
    unittest.main()
