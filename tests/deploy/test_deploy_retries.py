"""Repeat deployments against one disposable receiver and inspect its rollback files."""
import hashlib
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


HELPER = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-deploy.sh"
MIGRATIONS = {"P": "1", "R": "1", "A": "1", "B": "1,2", "C": "1,2", "D": "1,2,3"}


def binary(name):
    return ("#!/bin/sh\ncase \"$1\" in\n"
            f"--version) echo 'asaroton {name}' ;;\n"
            f"migration-versions) echo '{MIGRATIONS[name]}' ;;\n"
            "*) exit 2 ;;\nesac\n")


class DeployRetries(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.bin = self.root / "asaroton"
        tools = self.root / "tools"
        tools.mkdir()

        def command(name, script):
            path = tools / name
            path.write_text("#!/bin/sh\nset -eu\n" + script + "\n")
            path.chmod(0o700)

        # A simulated sleep advances the clock. Health checks and restarts stay local.
        command("date", 'wc -l < "$WORK/ticks"')
        command("sleep", 'echo tick >> "$WORK/ticks"')
        command("curl", '[ "$HEALTHY" = yes ]; if [ "$1" = -s ]; then printf 200; fi')
        command("id", '[ "$1" = -u ]; echo 1000')
        command("test-image", 'exit "$(cat "$WORK/image-code")"')
        (self.root / "ticks").touch()
        (self.root / "restarts").touch()
        (self.root / "schema").write_text("applied=\n")
        config = self.root / "config"
        config.write_text("""
BIN="$WORK/asaroton"
INCOMING="$WORK/incoming"
LOG="$WORK/log"
HEALTH_TIMEOUT=3
SCHEMA_CMD='cat "$WORK/schema"'
BACKUP_DIR="$WORK/backups"
STOP_CMD='echo stop >> "$WORK/stops" && touch "$WORK/stopped"'
DUMP_CMD=fixture_dump
fixture_dump() {
    [[ ! -e $BIN || -f $WORK/stopped ]] || return 1
    case "${DUMP_FAILURE:-}" in
      write) printf partial; return 1 ;;
      corrupt) printf partial ;;
      *) printf 'complete fixture' ;;
    esac
}
pg_restore() {
    # Truncation after the archive catalog is invisible to a list-only check.
    [[ " $* " == *" --list "* || " $* " == *" -l "* ]] ||
        [[ "$(cat -- "${!#}")" == "complete fixture" ]]
}
RESTART_CMD=fixture_start
fixture_start() {
    if [[ -n ${DUMP_FAILURE:-} && -n $(find "$BACKUP_DIR" -type f ! -name "*.dump" -print -quit) ]]; then
        echo 'partial dump still present during service recovery' >&2
        return 1
    fi
    "$BIN" --version >> "$WORK/restarts" &&
        rm -f "$WORK/stopped" &&
        echo "applied=$("$BIN" migration-versions)" > "$WORK/schema" &&
        echo "${IMAGE_AFTER_RESTART:-0}" > "$WORK/image-code"
}
RESET_CMD=true
ACTIVE_CMD='[ -f "$BIN" ] && [ ! -e "$WORK/stopped" ]'
IMAGE_CMD="${FIXTURE_IMAGE_CMD:-true}"
systemctl() {
    [[ $* = 'show -p ActiveState --value asaroton' ]] || return 1
    if eval "$ACTIVE_CMD"; then echo active; else echo inactive; fi
}
""")
        self.env = {"PATH": f"{tools}:{os.defpath}", "WORK": work.name,
                    "ASAROTON_DEPLOY_CONF": str(config)}

    def install(self, name, suffix=""):
        path = self.bin.with_suffix(suffix)
        path.write_text(binary(name))
        path.chmod(0o700)
        if not suffix:
            (self.root / "schema").write_text(f"applied={MIGRATIONS[name]}\n")

    def deploy(self, name, *, healthy, expected, image_code=None, image_after_restart=0):
        data = binary(name)
        checksum = hashlib.sha256(data.encode()).hexdigest()
        env = {**self.env, "HEALTHY": "yes" if healthy else "no"}
        if image_code is not None:
            (self.root / "image-code").write_text(str(image_code))
            env["FIXTURE_IMAGE_CMD"] = "test-image"
            env["IMAGE_AFTER_RESTART"] = str(image_after_restart)
        result = subprocess.run(["bash", HELPER, "deploy", checksum], input=data, text=True,
                                capture_output=True, timeout=30, env=env)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)

    def assert_state(self, current, previous, replaced, restarts):
        for suffix, name in (("", current), (".previous", previous), (".replaced", replaced)):
            path = self.bin.with_suffix(suffix)
            if name is None:
                self.assertFalse(path.exists(), path.name)
            else:
                self.assertEqual(path.read_text(), binary(name), path.name)
        actual = (self.root / "restarts").read_text().splitlines()
        self.assertEqual(actual, [f"asaroton {name}" for name in restarts])

    def start_failed_upgrade(self):
        self.install("A")
        self.install("P", ".previous")
        self.deploy("B", healthy=False, expected=2)
        self.assert_state("B", "P", "A", ["B"])

    def test_status_reports_image_without_changing_the_service_or_binaries(self):
        self.install("A")
        self.install("P", ".previous")
        self.install("R", ".replaced")
        with (self.root / "config").open("a") as config:
            config.write("""ACTIVE_CMD='[ "$HEALTHY" = yes ]'
RESET_CMD='echo reset >> "$WORK/restarts"'
""")
        installed = hashlib.sha256(binary("A").encode()).hexdigest()[:12]
        previous = hashlib.sha256(binary("P").encode()).hexdigest()[:12]
        for code, image, active, health in ((0, "match", "yes", "200"), (2, "different", "yes", "200"),
                                             (1, "unknown", "no", "000"), (17, "unknown", "yes", "200")):
            with self.subTest(code=code):
                (self.root / "image-code").write_text(str(code))
                env = {**self.env, "HEALTHY": active, "FIXTURE_IMAGE_CMD": "test-image"}
                result = subprocess.run(["bash", HELPER, "status"], env=env, capture_output=True,
                                        text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(result.stdout.strip().split(), [
                    f"host={os.uname().nodename}", f"running={installed}", f"previous={previous}",
                    f"active={active}", f"health={health}", "schema=1", f"image={image}",
                ])
                self.assert_state("A", "P", "R", [])
                self.assertFalse((self.root / "incoming").exists())

    def test_status_reports_unknown_if_the_binary_is_replaced_during_the_image_check(self):
        self.install("A")
        self.install("B", ".next")
        # The fixture publishes B after status hashes A, then reports a successful image check.
        env = {**self.env, "HEALTHY": "yes", "FIXTURE_IMAGE_CMD": 'mv -- "$BIN.next" "$BIN"'}
        result = subprocess.run(["bash", HELPER, "status"], env=env, capture_output=True,
                                text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        fields = dict(field.split("=", 1) for field in result.stdout.split())
        self.assertEqual(fields["running"], hashlib.sha256(binary("A").encode()).hexdigest()[:12])
        self.assertEqual(fields["image"], "unknown")
        self.assert_state("B", None, None, [])

    def test_new_release_needs_two_matching_image_samples(self):
        self.install("A")
        self.install("P", ".previous")
        # HTTP keeps succeeding, but the process identity is confirmed only at the first sample.
        self.env["FIXTURE_IMAGE_CMD"] = (
            'echo sample >> "$WORK/image-samples"; [ "$(wc -l < "$WORK/image-samples")" -eq 1 ]'
        )
        self.deploy("B", healthy=True, expected=2)
        self.assert_state("B", "P", "A", ["B"])
        self.assertGreaterEqual(len((self.root / "image-samples").read_text().splitlines()), 2)

    def test_automatic_rollback_confirms_the_restored_image(self):
        self.install("A")
        self.install("P", ".previous")
        # The installed candidate has the same schema; only the restored executable matches.
        self.env["FIXTURE_IMAGE_CMD"] = (
            'image=$("$BIN" --version); echo "$image" >> "$WORK/image-samples"; [ "$image" = "asaroton A" ]'
        )
        self.deploy("R", healthy=True, expected=1)
        self.assert_state("A", "P", None, ["R", "A"])
        samples = (self.root / "image-samples").read_text().splitlines()
        self.assertIn("asaroton R", samples)
        self.assertEqual(samples[-2:], ["asaroton A", "asaroton A"])

    def test_manual_rollback_rejects_an_answering_different_image(self):
        self.start_failed_upgrade()
        env = {**self.env, "HEALTHY": "yes", "FIXTURE_IMAGE_CMD": "test-image", "IMAGE_AFTER_RESTART": "2"}
        result = subprocess.run(["bash", HELPER, "rollback"], env=env,
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assert_state("P", "B", "A", ["B", "P"])

    def test_only_a_schema_upgrade_stops_the_writer_and_creates_a_private_dump(self):
        self.install("A")
        self.deploy("R", healthy=True, expected=0)
        self.assertFalse((self.root / "stops").exists())
        self.deploy("B", healthy=True, expected=0)
        backups = self.root / "backups"
        archive, = backups.glob("*.dump")
        self.assertEqual(archive.read_text(), "complete fixture")
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
        self.assertEqual(backups.stat().st_mode & 0o777, 0o700)
        self.deploy("B", healthy=True, expected=0)
        self.deploy("C", healthy=True, expected=0)
        self.assertEqual((self.root / "stops").read_text().splitlines(), ["stop"])
        self.assertEqual(list(backups.glob("*.dump")), [archive])
        self.deploy("D", healthy=True, expected=0)
        self.assertEqual(len(list(backups.glob("*.dump"))), 2)
        self.assertEqual(archive.read_text(), "complete fixture")
        self.assertEqual((self.root / "stops").read_text().splitlines(), ["stop", "stop"])

    def test_failed_or_unreadable_dump_restarts_the_old_writer_without_migrating(self):
        self.install("A")
        self.install("P", ".previous")
        backups = self.root / "backups"
        backups.mkdir(mode=0o700)
        earlier = backups / "earlier.dump"
        earlier.write_text("previous archive")
        for attempt, failure in enumerate(("write", "corrupt"), 1):
            with self.subTest(failure=failure):
                self.env["DUMP_FAILURE"] = failure
                self.deploy("B", healthy=True, expected=1)
                self.assertEqual(self.bin.read_text(), binary("A"))
                self.assertEqual(self.bin.with_suffix(".previous").read_text(), binary("P"))
                self.assertEqual((self.root / "schema").read_text(), "applied=1\n")
                self.assertFalse((self.root / "stopped").exists())
                self.assertEqual((self.root / "restarts").read_text().splitlines(), ["asaroton A"] * attempt)
                self.assertEqual(list(backups.iterdir()), [earlier])
                self.assertEqual(earlier.read_text(), "previous archive")

    def test_backup_flushes_before_and_after_publication_and_recovers_on_failure(self):
        self.install("A")
        self.install("P", ".previous")
        with (self.root / "config").open("a") as out:
            out.write("""
pg_restore() {
    [[ "$(cat -- "${!#}")" == "complete fixture" ]] && echo verified >> "$WORK/steps"
}
ln() { command ln "$@" && echo published >> "$WORK/steps"; }
sync() { echo "unexpected sync command" >> "$WORK/steps"; return 1; }
python3() {
    local stage
    case "${!#}" in
        "$BACKUP_DIR"/.schema-*) stage=archive ;;
        "$BACKUP_DIR") stage=directory ;;
        *) return 1 ;;
    esac
    echo "$stage" >> "$WORK/steps"
    # /dev/null opens successfully but fsync returns EINVAL on Linux.
    if [[ $stage = "$FAIL_FLUSH" ]]; then set -- "${@:1:$#-1}" /dev/null; fi
    command python3 "$@"
}
RESTART_CMD='echo restart >> "$WORK/steps" && fixture_start'
""")
        backups = self.root / "backups"
        steps = self.root / "steps"
        restarts = []
        for failure, expected_steps, archive_count in (
            ("archive", ["verified", "archive", "restart"], 0),
            ("directory", ["verified", "archive", "published", "directory", "restart"], 1),
            ("none", ["verified", "archive", "published", "directory", "restart"], 2),
        ):
            with self.subTest(failure=failure):
                steps.write_text("")
                self.env["FAIL_FLUSH"] = failure
                self.deploy("B", healthy=True, expected=0 if failure == "none" else 1)
                self.assertEqual(steps.read_text().splitlines(), expected_steps)
                restarts.append("B" if failure == "none" else "A")
                if failure == "none":
                    self.assert_state("B", "A", None, restarts)
                else:
                    self.assert_state("A", "P", None, restarts)
                    self.assertEqual((self.root / "schema").read_text(), "applied=1\n")
                self.assertFalse((self.root / "stopped").exists())
                archives = list(backups.iterdir())
                self.assertEqual(len(archives), archive_count)
                for archive in archives:
                    self.assertEqual(archive.suffix, ".dump")
                    self.assertEqual(archive.read_text(), "complete fixture")

    def test_retry_resumes_an_inactive_candidate_without_replacing_the_original_dump(self):
        self.install("A")
        (self.root / "no-start").touch()
        with (self.root / "config").open("a") as out:
            out.write("""
RESTART_CMD='[ ! -e "$WORK/no-start" ] && fixture_start'
systemctl() {
    [[ $* = 'show -p ActiveState --value asaroton' ]] || return 1
    if [[ -e $WORK/stopped ]]; then echo inactive; else echo active; fi
}
""")
        self.deploy("B", healthy=True, expected=1)
        self.assert_state("B", None, "A", [])
        self.assertTrue((self.root / "stopped").is_file())
        self.assertEqual((self.root / "schema").read_text(), "applied=1\n")
        original, = (self.root / "backups").glob("*.dump")
        original_inode = original.stat().st_ino
        (self.root / "no-start").unlink()
        self.deploy("B", healthy=True, expected=0)
        self.assert_state("B", "A", None, ["B"])
        self.assertEqual((self.root / "schema").read_text(), "applied=1,2\n")
        self.assertEqual(original.stat().st_ino, original_inode)
        self.assertEqual(original.read_text(), "complete fixture")

    def test_retry_leaves_an_activating_candidate_with_a_pending_migration_running(self):
        self.install("A")
        state = self.root / "service-state"
        state.write_text("active")
        with (self.root / "config").open("a") as out:
            out.write("""
ACTIVE_CMD='[ "$(cat "$WORK/service-state")" = active ]'
RESTART_CMD='echo attempt >> "$WORK/start-attempts" && rm -f "$WORK/stopped" && echo activating > "$WORK/service-state"'
systemctl() {
    [[ $* = 'show -p ActiveState --value asaroton' ]] || return 1
    cat "$WORK/service-state"
}
""")
        self.deploy("B", healthy=False, expected=2)
        original, = (self.root / "backups").glob("*.dump")
        self.deploy("B", healthy=False, expected=2)
        self.assertEqual((self.root / "schema").read_text(), "applied=1\n")
        # The ongoing migration completes; a later receipt can confirm the candidate.
        (self.root / "schema").write_text("applied=1,2\n")
        state.write_text("active")
        self.deploy("B", healthy=True, expected=0)
        self.assertEqual((self.root / "start-attempts").read_text().splitlines(), ["attempt"])
        self.assertEqual(list((self.root / "backups").glob("*.dump")), [original])

    def test_identical_retries_follow_health_and_preserve_backups(self):
        self.start_failed_upgrade()
        self.deploy("B", healthy=False, expected=2)
        self.assert_state("B", "P", "A", ["B"])
        self.deploy("B", healthy=True, expected=0)
        self.assert_state("B", "A", None, ["B"])
        self.deploy("B", healthy=True, expected=0)
        self.assert_state("B", "A", None, ["B"])

    def test_first_install_stays_unhealthy_on_identical_retry(self):
        self.deploy("B", healthy=False, expected=2)
        self.assert_state("B", None, None, ["B"])
        self.deploy("B", healthy=False, expected=2)
        self.assert_state("B", None, None, ["B"])

    def test_corrective_first_install_does_not_save_unhealthy_predecessor(self):
        self.deploy("B", healthy=False, expected=2)
        self.assert_state("B", None, None, ["B"])
        self.deploy("C", healthy=False, expected=2)
        self.assert_state("C", None, None, ["B", "C"])
        self.deploy("C", healthy=True, expected=0)
        self.assert_state("C", None, None, ["B", "C"])

    def test_failed_corrective_build_preserves_original_until_recovery(self):
        self.start_failed_upgrade()
        # C has exactly the migrations B has already applied.
        self.deploy("C", healthy=False, expected=2)
        self.assert_state("C", "P", "A", ["B", "C"])
        self.deploy("C", healthy=True, expected=0)
        self.assert_state("C", "A", None, ["B", "C"])

    def test_healthy_corrective_build_promotes_original(self):
        self.start_failed_upgrade()
        self.deploy("C", healthy=True, expected=0)
        self.assert_state("C", "A", None, ["B", "C"])

    def test_corrective_build_waits_for_image_confirmation_before_promoting(self):
        self.start_failed_upgrade()
        self.deploy("C", healthy=True, expected=2, image_code=0, image_after_restart=1)
        self.assert_state("C", "P", "A", ["B", "C"])
        self.deploy("C", healthy=True, expected=0, image_code=0)
        self.assert_state("C", "A", None, ["B", "C"])

    def test_interrupted_corrective_install_keeps_original_recovery_for_retry(self):
        self.start_failed_upgrade()
        failing_install = self.root / "tools" / "install"
        failing_install.write_text('#!/bin/sh\necho attempted >> "$WORK/install-attempts"\nexit 1\n')
        failing_install.chmod(0o700)
        try:
            self.deploy("C", healthy=True, expected=1)
        finally:
            failing_install.unlink()
        self.assertEqual((self.root / "install-attempts").read_text(), "attempted\n")
        self.assert_state("B", "P", "A", ["B"])
        self.deploy("B", healthy=True, expected=0)
        self.assert_state("B", "A", None, ["B"])

    def test_identical_replaced_file_preserves_distinct_previous(self):
        self.install("A")
        self.install("A", ".replaced")
        self.install("P", ".previous")
        self.deploy("A", healthy=True, expected=0)
        self.assertEqual(self.bin.read_text(), binary("A"))
        self.assertEqual(self.bin.with_suffix(".previous").read_text(), binary("P"))
        self.assertEqual((self.root / "restarts").read_text(), "")

    def test_running_image_mismatch_restarts_the_installed_binary_once(self):
        self.install("A")
        self.install("P", ".previous")
        self.deploy("A", healthy=True, expected=0, image_code=2)
        self.assert_state("A", "P", None, ["A"])

    def test_unknown_running_image_preserves_unresolved_install(self):
        self.start_failed_upgrade()
        self.deploy("B", healthy=True, expected=2, image_code=1)
        self.assert_state("B", "P", "A", ["B"])

    def test_unmarked_legacy_replaced_file_survives_the_next_deploy(self):
        self.install("A")
        self.install("P", ".previous")
        self.install("R", ".replaced")
        self.deploy("A", healthy=True, expected=0)
        self.assert_state("A", "P", "R", [])
        self.deploy("B", healthy=True, expected=0)
        self.assert_state("B", "A", None, ["B"])
        digest = hashlib.sha256(binary("R").encode()).hexdigest()
        self.assertEqual(self.bin.with_suffix(f".recovery-{digest}").read_text(), binary("R"))

    def test_manual_rollback_then_identical_upload_keeps_recovery_files(self):
        self.start_failed_upgrade()
        result = subprocess.run(["bash", HELPER, "rollback"], env={**self.env, "HEALTHY": "yes"},
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_state("P", "B", "A", ["B", "P"])
        self.deploy("P", healthy=True, expected=0)
        self.assert_state("P", "B", "A", ["B", "P"])

    def test_occupied_archive_path_preserves_binaries_and_skips_restart(self):
        self.install("A")
        self.install("P", ".previous")
        self.install("R", ".replaced")
        digest = hashlib.sha256(binary("R").encode()).hexdigest()
        archive = self.bin.with_suffix(f".recovery-{digest}")
        archive.write_text("existing archive contents")
        self.deploy("B", healthy=True, expected=1)
        self.assert_state("A", "P", "R", [])
        self.assertEqual(archive.read_text(), "existing archive contents")


class InstalledImage(unittest.TestCase):
    def test_same_digest_receipt_checks_the_live_executable(self):
        executable = Path("/bin/sleep")
        with tempfile.TemporaryDirectory() as work, subprocess.Popen([executable, "60"]) as child:
            try:
                root = Path(work)
                running = root / "running"
                running.symlink_to(executable)
                copied = root / "copied"
                copied.write_bytes(executable.read_bytes())
                copied.chmod(0o700)
                different = root / "different"
                different.write_bytes(Path("/bin/true").read_bytes())
                different.chmod(0o700)
                known = root / "known"
                known.write_text(binary("A"))
                known.chmod(0o700)
                self.assertFalse(copied.samefile(running))

                config = root / "config"
                config.write_text("""
BIN="$FIXTURE_BIN"
INCOMING="$WORK/incoming"
LOG="$WORK/log"
HEALTH_TIMEOUT=3
SCHEMA_CMD='echo applied=1'
ACTIVE_CMD=true
RESET_CMD=true
RESTART_CMD='echo restart >> "$WORK/restarts"'
id() { [[ $1 = -u ]] && echo 1000; }
systemctl() { [[ $* = 'show -p MainPID --value asaroton' ]] && echo "$FIXTURE_PID"; }
curl() { if [[ $1 = -s ]]; then printf 200; fi; }
date() { if [[ $1 = +%s ]]; then wc -l < "$WORK/ticks"; else command date "$@"; fi; }
sleep() { echo tick >> "$WORK/ticks"; }
""")
                (root / "ticks").touch()
                for installed, expected, restarts in ((running, 0, []), (copied, 0, []),
                                                       (known, 2, ["restart"]), (different, 1, [])):
                    with self.subTest(installed=installed.name):
                        (root / "restarts").write_text("")
                        image = installed.read_bytes()
                        digest = hashlib.sha256(image).hexdigest()
                        env = {"PATH": os.defpath, "WORK": work, "FIXTURE_PID": str(child.pid),
                               "FIXTURE_BIN": str(installed), "ASAROTON_DEPLOY_CONF": str(config)}
                        result = subprocess.run(["bash", HELPER, "deploy", digest], input=image,
                                                capture_output=True, timeout=30, env=env)
                        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                        self.assertEqual((root / "restarts").read_text().splitlines(), restarts)
                        if expected == 0:
                            self.assertIn(f"{digest[:12]} is already installed and healthy".encode(),
                                          result.stdout)
            finally:
                child.terminate()


if __name__ == "__main__":
    unittest.main()
