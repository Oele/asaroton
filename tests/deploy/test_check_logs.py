"""Exercise the failed-check path of deploy.sh in an isolated checkout."""
import fcntl
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


def executable(path, commands):
    path.write_text("#!/bin/sh\n" + commands + "\n")
    path.chmod(0o700)


class DeployCheckLogs(unittest.TestCase):
    def test_retention_and_overlapping_checks(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            scripts = root / "scripts"
            scripts.mkdir()
            deploy = scripts / "deploy.sh"
            shutil.copy(Path(__file__).resolve().parents[2] / "scripts/deploy.sh", deploy)
            executable(scripts / "check.sh", 'echo "$CHECK_MESSAGE"; exit 1')
            tools = root / "bin"
            tools.mkdir()
            executable(tools / "git", 'case "$1" in\n'
                       '  fetch|status) exit 0 ;;\n'
                       '  rev-parse|log) echo 123abcd ;;\n'
                       '  *) exit 2 ;;\nesac')
            executable(tools / "date", "echo 20260101-120000")
            executable(tools / "sudo", '[ "$*" = "-n /usr/local/sbin/asaroton-deploy backup-protocol" ] || exit 99\necho 1')
            executable(tools / "cargo", '[ "$1" = metadata ] || exit 99\n'
                       'printf \'{"target_directory":"%s/target"}\\n\' "$HOME"')
            executable(tools / "ssh", "exit 99")
            cache = root / "cache with spaces"
            logs = cache / "asaroton-deploy"
            logs.mkdir(parents=True)
            history = []
            for i in range(12):
                path = logs / f"check-history-{i}.log"
                path.touch()
                os.utime(path, (100 + i, 100 + i))
                history.append(path)

            active = logs / "check-active.log"
            saved = []
            with active.open("w") as writer:
                writer.write("still running\n")
                writer.flush()
                os.utime(active, (1, 1))
                fcntl.flock(writer, fcntl.LOCK_EX)
                for message in ("first failed check", "second failed check"):
                    env = {"HOME": str(root), "PATH": f"{tools}:{os.defpath}",
                           "XDG_CACHE_HOME": str(cache), "CHECK_MESSAGE": message}
                    result = subprocess.run([deploy, "local"], env=env, cwd=root,
                                            capture_output=True, text=True, timeout=10)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn(message, result.stdout)
                    self.assertIn("full log: ", result.stderr)
                    saved.append(Path(result.stderr.split("full log: ")[-1].rstrip().removesuffix(")")))
                    old_to_keep = 10 - len(saved)
                    self.assertEqual(set(logs.glob("check-*.log")),
                                     {active, *saved, *history[-old_to_keep:]})

                self.assertEqual(active.read_text(), "still running\n")
                self.assertEqual([path.read_text().strip() for path in saved],
                                 ["first failed check", "second failed check"])


if __name__ == "__main__":
    unittest.main()
