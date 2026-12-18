"""scripts/complement-test-exec.sh and the per-binary TMPDIR of scripts/complement.sh (#434)."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WRAPPER = ROOT / "scripts/complement-test-exec.sh"
SCRIPT = ROOT / "scripts/complement.sh"


class TestExec(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="Exec Tmp.")))

    def run_wrapper(self, *command):
        return subprocess.run([str(WRAPPER), *command], env={"PATH": os.defpath, "TMPDIR": str(self.tmp)},
                              text=True, capture_output=True, timeout=10)

    def test_each_binary_gets_a_new_directory_below_tmpdir(self):
        seen = []
        for _ in range(2):
            result = self.run_wrapper("sh", "-c", 'printf %s "$TMPDIR"; touch "$TMPDIR/complement.key"')
            self.assertEqual(result.returncode, 0, result.stderr)
            dir = Path(result.stdout)
            self.assertEqual(dir.parent, self.tmp)
            self.assertTrue(dir.name.startswith("pkg."))
            self.assertTrue((dir / "complement.key").exists())
            seen.append(dir)
        self.assertNotEqual(seen[0], seen[1])
        self.assertFalse((self.tmp / "complement.key").exists())

    def test_arguments_and_exit_status_pass_through(self):
        result = self.run_wrapper("sh", "-c", 'printf "%s|" "$@"; exit 3', "sh", "-test.v", "a b")
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "-test.v|a b|")

    def test_no_directory_no_run(self):
        result = subprocess.run([str(WRAPPER), "sh", "-c", "echo ran"], text=True, capture_output=True,
                                env={"PATH": os.defpath, "TMPDIR": str(self.tmp / "missing")}, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("ran", result.stdout)


class EarlierDirectories(unittest.TestCase):
    def test_complement_sh_removes_the_directories_of_earlier_runs_only(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        script = root / "scripts/complement.sh"
        script.parent.mkdir()
        lock = "/tmp/asaroton-complement-$(id -u).lock"
        script.write_text(SCRIPT.read_text().replace(lock, "$HOME/lock"))
        (root / "tests/complement").mkdir(parents=True)
        (root / "tests/complement/expected-failures.txt").write_text("")
        for tool, body in {"flock": "", "docker": "", "git": "exit 1\n",
                           "go": 'ls "$TMPDIR" > "$HOME/left"\nprintf "%s\\n" "$@" > "$HOME/args"\n'}.items():
            (root / tool).write_text("#!/bin/sh\n" + body)
            (root / tool).chmod(0o700)
        tmp = root / ".cache/asaroton-complement/tmp"
        (tmp / "pkg.old1").mkdir(parents=True)
        (tmp / "pkg.old1/complement.crt").write_text("x")
        (tmp / "go-build123").mkdir()
        result = subprocess.run(["bash", str(script)], text=True, capture_output=True, timeout=10,
                                env={"HOME": str(root), "COMPLEMENT_DIR": str(root), "PATH": f"{root}:{os.defpath}"})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((root / "left").read_text().split(), ["go-build123"])
        args = (root / "args").read_text().splitlines()
        self.assertEqual(args[args.index("-exec") + 1], f"'{root}/scripts/complement-test-exec.sh'")


if __name__ == "__main__":
    unittest.main()
