"""Check multi-host status reporting with disposable sudo and ssh commands."""
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/deploy.sh"
TOOL = "/usr/local/sbin/asaroton-deploy"
REMOTE = "root@fixture.invalid"


class DeployStatus(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        tools = self.root / "bin"
        tools.mkdir()
        for name in ("bash", "cat", "dirname"):
            (tools / name).symlink_to(Path("/usr/bin") / name)
        for name, host, validate in (
            ("sudo", "local", f'[ "$#" = 3 ] && [ "$1 $2 $3" = "-n {TOOL} status" ]'),
            ("ssh", "remote", f'''
                while [ "$#" -gt 2 ]; do shift; done
                [ "$1" = "{REMOTE}" ] && [ "$2" = "$REMOTE_REQUEST" ]
            '''),
        ):
            stub = tools / name
            stub.write_text(f'''#!/bin/sh
set -eu
echo {host} >> "$HOME/calls"
{validate.strip()} || exit 98
if [ "${host.upper()}_RC" -ne 0 ]; then
    echo "{host} helper failed" >&2
    exit "${host.upper()}_RC"
fi
echo "host={host} active=yes health=200"
''')
            stub.chmod(0o700)
        self.env = {"HOME": work.name, "PATH": str(tools)}

    def exercise(self, local_rc, remote_rc=None, *, use_key=False):
        env = {**self.env, "LOCAL_RC": str(local_rc)}
        expected = [("local", local_rc)]
        if remote_rc is not None:
            expected.append(("remote", remote_rc))
            env.update(ASAROTON_DEPLOY_REMOTE=REMOTE, REMOTE_RC=str(remote_rc),
                       REMOTE_REQUEST="status" if use_key else f"{TOOL} status")
        if use_key:
            key = self.root / ".config/asaroton-deploy/id_ed25519"
            key.parent.mkdir(parents=True)
            key.touch()
        result = subprocess.run([SCRIPT, "status"], env=env, text=True, capture_output=True,
                                timeout=5)
        self.assertEqual((self.root / "calls").read_text().splitlines(),
                         [host for host, _ in expected], result.stderr)
        self.assertEqual(result.returncode, local_rc or remote_rc or 0, result.stderr)
        for host, rc in expected:
            if rc:
                self.assertIn(f"{host} helper failed", result.stderr)
            else:
                self.assertIn(f"host={host} active=yes health=200", result.stdout.splitlines())

    def test_both_healthy_with_restricted_key(self):
        self.exercise(0, 0, use_key=True)

    def test_local_failure_still_reports_remote(self):
        self.exercise(73, 0)

    def test_remote_failure_retains_local_status(self):
        self.exercise(0, 255)

    def test_both_fail_and_first_exit_status_is_preserved(self):
        self.exercise(73, 255)

    def test_local_only_healthy(self):
        self.exercise(0)

    def test_local_only_failed(self):
        self.exercise(73)


if __name__ == "__main__":
    unittest.main()
