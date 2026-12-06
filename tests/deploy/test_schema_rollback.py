"""Exercise automatic schema-based rollback with a disposable receiver."""
import hashlib
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


HELPER = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-deploy.sh"
OLD = "#!/bin/sh\necho 'asaroton running'\n"
CANDIDATE = "#!/bin/sh\necho 'asaroton candidate'\n"
PREVIOUS = "#!/bin/sh\necho 'asaroton previous'\n"


class SchemaRollback(unittest.TestCase):
    def exercise(self, before, after, *, restored=False, diagnostic=None, healthy=False,
                 first_install=False):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            tools = root / "tools"
            tools.mkdir()

            def command(name, script):
                path = tools / name
                path.write_text("#!/bin/sh\nset -eu\n" + script + "\n")
                path.chmod(0o700)

            installed = root / "installed"
            installed.mkdir()
            current = installed / "current"
            previous = installed / "current.previous"
            replaced = installed / "current.replaced"
            if not first_install:
                current.write_text(OLD)
                previous.write_text(PREVIOUS)
            (root / "old").write_text(OLD)
            for phase, (output, status) in (("before", before), ("after", after)):
                (root / phase).write_text(output)
                (root / (phase + ".status")).write_text(str(status))

            command("schema-read", """
phase=after
if [ ! -f "$BIN" ] || cmp -s "$BIN" "$WORK/old"; then phase=before; fi
echo "$phase" >> "$WORK/reads"
cat "$WORK/$phase"
exit "$(cat "$WORK/$phase.status")"
""")
            # Advance health-check deadlines without sleeping or making HTTP requests.
            command("date", """
if [ "$1" = "+%s" ]; then
    tick=$(($(cat "$WORK/clock") + 1))
    echo "$tick" > "$WORK/clock"
    echo "$tick"
else
    echo fixture-date
fi
""")
            (root / "clock").write_text("0")
            command("sleep", ":")
            command("curl", '[ "$HEALTHY" = yes ] || cmp -s "$BIN" "$WORK/old"')
            command("id", '[ "$1" = -u ]; echo 1000')
            config = root / "config"
            config.write_text("""
export BIN="$WORK/installed/current"
INCOMING="$WORK/incoming"
LOG="$WORK/log"
HEALTH_TIMEOUT=4
SCHEMA_CMD='schema-read'
RESTART_CMD='sha256sum "$BIN" >> "$WORK/restarts"'
RESET_CMD='true'
ACTIVE_CMD='true'
""")
            env = {"PATH": f"{tools}:{os.defpath}", "ASAROTON_DEPLOY_CONF": str(config),
                   "WORK": work, "HEALTHY": "yes" if healthy else "no"}
            candidate_hash = hashlib.sha256(CANDIDATE.encode()).hexdigest()
            result = subprocess.run(["bash", HELPER, "deploy", candidate_hash], input=CANDIDATE,
                                    capture_output=True, text=True, env=env, timeout=10)
            self.assertEqual(result.returncode, 0 if healthy else 1 if restored else 2,
                             result.stdout + result.stderr)
            restarts = [line.split()[0] for line in (root / "restarts").read_text().splitlines()]
            expected_restarts = [candidate_hash]
            if restored:
                expected_restarts.append(hashlib.sha256(OLD.encode()).hexdigest())
            self.assertEqual(restarts, expected_restarts)
            self.assertEqual(current.read_text(), OLD if restored else CANDIDATE)
            if first_install:
                self.assertFalse(previous.exists())
            else:
                self.assertEqual(previous.read_text(), OLD if healthy else PREVIOUS)
            if first_install or healthy or restored:
                self.assertFalse(replaced.exists())
            else:
                self.assertEqual(replaced.read_text(), OLD)
            if not healthy:
                self.assertEqual((root / "reads").read_text().splitlines(), ["before", "after"])
            if diagnostic:
                self.assertIn(diagnostic, result.stdout.lower())
                self.assertIn(diagnostic, (root / "log").read_text().lower())

    def test_equal_verified_versions_restore_running_binary(self):
        for before, after in (("38", "38"), ("0", "0"), ("0007", "7"), ("38\n", "38\n")):
            with self.subTest(before=before, after=after):
                self.exercise((before, 0), (after, 0), restored=True)

    def test_schema_change_retains_both_rollback_files(self):
        self.exercise(("31", 0), ("38", 0), diagnostic="from 31 to 38")

    def test_unavailable_readings_retain_both_rollback_files(self):
        known = ("38", 0)
        for bad in (("", 0), ("", 1), ("38", 1), ("unexpected", 0), ("38\n39\n", 0), ("38\n\n", 0)):
            for before, after, diagnostic in (
                (bad, known, "before=unknown, after=38"),
                (known, bad, "before=38, after=unknown"),
                (bad, bad, "before=unknown, after=unknown"),
            ):
                with self.subTest(before=before, after=after):
                    self.exercise(before, after, diagnostic=diagnostic)

    def test_healthy_candidate_can_deploy_with_unknown_before_version(self):
        self.exercise(("", 1), ("38", 0), healthy=True)

    def test_healthy_first_install(self):
        self.exercise(("", 1), ("38", 0), healthy=True, first_install=True)

    def test_unhealthy_first_install_has_no_prior_binary(self):
        self.exercise(("38", 0), ("38", 0), first_install=True, diagnostic="no prior binary")


if __name__ == "__main__":
    unittest.main()
