"""Exercise automatic schema-based rollback with a disposable receiver."""
import hashlib
import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path


HELPER = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-deploy.sh"
OLD = "#!/bin/sh\necho 'asaroton running'\n"
PREVIOUS = "#!/bin/sh\necho 'asaroton previous'\n"
APPLIED = ("applied=1,2,38\n", 0)


def candidate_program(history):
    script = "#!/bin/sh\ncase \"$1\" in\n--version) echo 'asaroton candidate' ;;\n"
    if history is not None:
        versions, status = history
        script += f"migration-versions) printf '%s' {shlex.quote(versions)}; exit {status} ;;\n"
    return script + "*) exit 2 ;;\nesac\n"


class SchemaRollback(unittest.TestCase):
    def exercise(self, before, after, *, restored=False, diagnostic=None, healthy=False,
                 first_install=False, history=("1,2,38\n", 0), expect_dump=None):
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
STOP_CMD=true
DUMP_CMD="printf 'fixture archive'"
pg_restore() { [[ "$(cat -- "${!#}")" == "fixture archive" ]]; }
RESTART_CMD='sha256sum "$BIN" >> "$WORK/restarts"'
RESET_CMD='true'
ACTIVE_CMD='[ -f "$BIN" ]'
IMAGE_CMD='true'
""")
            env = {"PATH": f"{tools}:{os.defpath}", "ASAROTON_DEPLOY_CONF": str(config),
                   "WORK": work, "HEALTHY": "yes" if healthy else "no"}
            candidate = candidate_program(history)
            candidate_hash = hashlib.sha256(candidate.encode()).hexdigest()
            result = subprocess.run(["bash", HELPER, "deploy", candidate_hash], input=candidate,
                                    capture_output=True, text=True, env=env, timeout=10)
            self.assertEqual(result.returncode, 0 if healthy else 1 if restored else 2,
                             result.stdout + result.stderr)
            restarts = [line.split()[0] for line in (root / "restarts").read_text().splitlines()]
            expected_restarts = [candidate_hash]
            if restored:
                expected_restarts.append(hashlib.sha256(OLD.encode()).hexdigest())
            self.assertEqual(restarts, expected_restarts)
            self.assertEqual(current.read_text(), OLD if restored else candidate)
            if first_install:
                self.assertFalse(previous.exists())
            else:
                self.assertEqual(previous.read_text(), OLD if healthy else PREVIOUS)
            if first_install or healthy or restored:
                self.assertFalse(replaced.exists())
            else:
                self.assertEqual(replaced.read_text(), OLD)
            dumps = list((root / "incoming/backups").glob("*.dump"))
            if expect_dump is not None:
                self.assertEqual(len(dumps), int(expect_dump))
            if not healthy:
                # A backup reads the schema again after stopping the writer.
                expected_reads = ["before", "before", "after"] if dumps else ["before", "after"]
                self.assertEqual((root / "reads").read_text().splitlines(), expected_reads)
            if diagnostic:
                self.assertIn(diagnostic, result.stdout.lower())
                self.assertIn(diagnostic, (root / "log").read_text().lower())

    def test_exact_verified_history_restores_running_binary(self):
        self.exercise(("applied=1,2,38", 0), APPLIED, restored=True, expect_dump=False)

    def test_pending_migrations_or_different_histories_retain_candidate(self):
        missing_middle = ("applied=1,38", 0)
        for before, after, required in (
            (missing_middle, missing_middle, "1,2,38"),
            (APPLIED, APPLIED, "1,3,38"),
            (missing_middle, APPLIED, "1,2,38"),
            (APPLIED, missing_middle, "1,2,38"),
            (APPLIED, APPLIED, "1,2,38,39"),
            (("applied=", 0), ("applied=", 0), "1"),
        ):
            with self.subTest(before=before, after=after, required=required):
                self.exercise(before, after, history=(required, 0), diagnostic="migration history")

    def test_legacy_scalar_does_not_establish_the_full_history(self):
        for before, after in ((("00038\n", 0), ("38", 0)), (("38", 0), APPLIED),
                              (APPLIED, ("38", 0)), (("0", 0), ("0", 0))):
            with self.subTest(before=before, after=after):
                self.exercise(before, after, diagnostic="migration history")

    def test_missing_or_unusable_candidate_history_retains_candidate(self):
        for history in (None, ("1,2,38", 1), ("1,,38", 0), ("1,2,38\n\n", 0),
                        ("2,1,38", 0), ("1,1,2,38", 0)):
            with self.subTest(history=history):
                self.exercise(APPLIED, APPLIED, history=history, diagnostic="migration history")

    def test_schema_change_retains_both_rollback_files(self):
        for before in (("applied=1,2,31", 0), ("00031\n", 0)):
            with self.subTest(before=before):
                self.exercise(before, APPLIED, diagnostic="from 31 to 38")

    def test_unavailable_readings_retain_both_rollback_files(self):
        for bad in (("", 0), ("", 1), ("38", 1), ("unexpected", 0), ("38\n39\n", 0),
                    ("38\n\n", 0), ("applied=1,,38", 0), ("applied=1,2,38\n", 1)):
            for before, after, diagnostic in (
                (bad, APPLIED, "before=unknown, after=38"),
                (APPLIED, bad, "before=38, after=unknown"),
                (bad, bad, "before=unknown, after=unknown"),
            ):
                with self.subTest(before=before, after=after):
                    self.exercise(before, after, diagnostic=diagnostic)

    def test_empty_verified_history_reports_schema_zero(self):
        self.exercise(("applied=", 0), ("", 1), diagnostic="before=0, after=unknown")

    def test_empty_database_requires_a_reported_empty_candidate_history(self):
        empty = ("applied=\n", 0)
        self.exercise(empty, empty, history=("\n", 0), restored=True)
        self.exercise(empty, empty, history=("", 0), diagnostic="migration history")

    def test_healthy_candidate_can_deploy_with_unknown_before_version(self):
        self.exercise(("", 1), APPLIED, healthy=True, expect_dump=True)

    def test_healthy_legacy_candidate_can_deploy(self):
        self.exercise(("38", 0), ("38", 0), healthy=True, history=None, expect_dump=True)

    def test_healthy_first_install(self):
        self.exercise(("", 1), APPLIED, healthy=True, first_install=True)

    def test_unhealthy_first_install_has_no_prior_binary(self):
        self.exercise(APPLIED, APPLIED, first_install=True, diagnostic="no prior binary")


if __name__ == "__main__":
    unittest.main()
