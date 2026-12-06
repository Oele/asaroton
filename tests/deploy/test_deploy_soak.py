"""Drive the combined local/remote deployment using disposable command stubs."""
import hashlib
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/deploy.sh"
ARTIFACT = b"#!/bin/sh\necho 'asaroton soak fixture'\n"
DIGEST = hashlib.sha256(ARTIFACT).hexdigest()


class DeploySoak(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        scripts = self.root / "scripts"
        tools = self.root / "bin"
        scripts.mkdir()
        tools.mkdir()
        self.deploy = scripts / "deploy.sh"
        shutil.copy(SCRIPT, self.deploy)
        (self.root / "artifact").write_bytes(ARTIFACT)

        def stub(path, body):
            path.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
            path.chmod(0o700)

        stub(scripts / "check.sh", 'echo check >> "$WORK/events"')
        stub(tools / "git", """
case "$1" in
    status|fetch) ;;
    rev-parse|log) echo 123abcd ;;
    *) exit 99 ;;
esac""")
        stub(tools / "cargo", """
case "$1" in
    metadata) printf '{"target_directory":"%s/target"}\n' "$WORK" ;;
    build)
        echo build >> "$WORK/events"
        dst="$CARGO_BUILD_BUILD_DIR/asaroton"
        install -m 0755 "$WORK/artifact" "$dst"
        printf '{"target":{"name":"asaroton"},"executable":"%s"}\n' "$dst" ;;
    *) exit 99 ;;
esac""")
        stub(tools / "sudo", """
[ "$1 $2" = "-n /usr/local/sbin/asaroton-deploy" ]
case "$3" in
    backup-protocol)
        echo local-protocol >> "$WORK/events"
        echo 1 ;;
    rollback)
        [ "$4" = backup-v1 ]
        echo local-rollback >> "$WORK/events" ;;
    deploy)
        [ "$4 $5" = "$DIGEST backup-v1" ]
        echo local-upload >> "$WORK/events"
        cat > "$WORK/local" ;;
    status)
        echo local-status >> "$WORK/events"
        cat "$WORK/status"
        exit "$STATUS_EXIT" ;;
    *) exit 99 ;;
esac""")
        stub(tools / "sleep", '[ "$1" = 17 ]; echo soak >> "$WORK/events"')
        stub(tools / "ssh", """
for arg do last=$arg; done
if [ "$last" = "/usr/local/sbin/asaroton-deploy backup-protocol" ]; then
    echo remote-protocol >> "$WORK/events"
    echo "${REMOTE_PROTOCOL:-1}"
    exit "${REMOTE_PROTOCOL_RC:-0}"
fi
if [ "$last" = "/usr/local/sbin/asaroton-deploy rollback backup-v1" ]; then
    echo remote-rollback >> "$WORK/events"
    exit 0
fi
[ "$last" = "/usr/local/sbin/asaroton-deploy deploy $DIGEST backup-v1" ]
echo remote-upload >> "$WORK/events"
cat > "$WORK/remote"
""")
        self.env = {"HOME": work.name, "WORK": work.name, "PATH": f"{tools}:{os.defpath}",
                    "DIGEST": DIGEST, "ASAROTON_DEPLOY_REMOTE": "fixture.invalid",
                    "ASAROTON_DEPLOY_SOAK": "17"}

    def exercise(self, extensions, *, uploaded, digest=DIGEST[:12], health="200", status_exit=0):
        line = f"host=local running={digest} previous=none active=yes health={health} schema=38"
        if extensions:
            line += " " + extensions
        (self.root / "status").write_text(line + "\n")
        result = subprocess.run([self.deploy, "all"], cwd=self.root, text=True, capture_output=True,
                                env={**self.env, "STATUS_EXIT": str(status_exit)}, timeout=10)
        expected = ["local-protocol", "remote-protocol", "check", "build",
                    "local-upload", "soak", "local-status"]
        if uploaded:
            expected.append("remote-upload")
        output = result.stdout + result.stderr
        self.assertEqual((self.root / "events").read_text().splitlines(), expected, output)
        self.assertEqual(result.returncode == 0, uploaded, output)
        self.assertEqual((self.root / "local").read_bytes(), ARTIFACT)
        remote = self.root / "remote"
        if uploaded:
            self.assertEqual(remote.read_bytes(), ARTIFACT)
        else:
            self.assertFalse(remote.exists())
        return output.lower()

    def test_incompatible_or_unreachable_remote_prevents_both_uploads(self):
        events = self.root / "events"
        for protocol, rc in (("0", "0"), ("1", "255")):
            with self.subTest(protocol=protocol, rc=rc):
                events.unlink(missing_ok=True)
                result = subprocess.run(
                    [self.deploy, "all"], cwd=self.root, text=True, capture_output=True,
                    env={**self.env, "REMOTE_PROTOCOL": protocol, "REMOTE_PROTOCOL_RC": rc},
                    timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("pre-upgrade database dumps unavailable", result.stderr)
                self.assertEqual(events.read_text().splitlines(), ["local-protocol", "remote-protocol"])

    def test_rollback_uses_the_backup_capable_receiver_on_the_selected_host(self):
        events = self.root / "events"
        for host in ("local", "remote"):
            with self.subTest(host=host):
                events.unlink(missing_ok=True)
                subprocess.run([self.deploy, f"rollback-{host}"], cwd=self.root, env=self.env,
                               check=True, timeout=10)
                self.assertEqual(events.read_text().splitlines(), [f"{host}-protocol", f"{host}-rollback"])

    def test_running_image_matches_after_soak(self):
        self.exercise("image=match", uploaded=True)

    def test_extensions_can_surround_the_verified_image(self):
        self.exercise("uptime=9 image=match build=release", uploaded=True)

    def test_conflicting_image_fields_prevent_upload(self):
        self.exercise("image=match image=different", uploaded=False)

    def test_multiline_status_prevents_upload(self):
        self.exercise("image=match\nsecond=line", uploaded=False)

    def test_running_image_differs_after_soak(self):
        self.exercise("image=different", uploaded=False)

    def test_running_image_unknown_after_soak(self):
        self.exercise("image=unknown", uploaded=False)

    def test_present_but_empty_image_prevents_upload(self):
        self.exercise("image=", uploaded=False)

    def test_legacy_receiver_reports_compatibility_and_uploads(self):
        output = self.exercise("", uploaded=True)
        self.assertRegex(output, r"legacy|older|compatib|without .*image|no .*image")
        self.assertRegex(output, r"image|executable|process identity")

    def test_wrong_digest_prevents_upload(self):
        self.exercise("image=match", digest="000000000000", uploaded=False)

    def test_health_code_must_match_exactly(self):
        self.exercise("image=match", health="2001", uploaded=False)

    def test_unsuccessful_status_prevents_upload(self):
        self.exercise("image=match", status_exit=1, uploaded=False)


if __name__ == "__main__":
    unittest.main()
