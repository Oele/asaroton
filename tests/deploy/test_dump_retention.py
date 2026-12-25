"""Which pre-upgrade dumps the deploy receiver removes after a healthy deploy."""
import hashlib
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path


RECEIVER = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-deploy.sh"
CONFIG = """
BIN="$WORK/asaroton"
LOG="$WORK/log"
INCOMING="$WORK/incoming"
SCHEMA_CMD='echo applied=1'
STOP_CMD=true
DUMP_CMD="printf archive"
pg_restore() { :; }
RESTART_CMD=true
RESET_CMD=true
ACTIVE_CMD=true
IMAGE_CMD=true
curl() { [ ! -e "$WORK/unhealthy" ]; }
sleep() { :; }
HEALTH_TIMEOUT=2
"""


def release(name, history="1"):
    return (f"#!/bin/sh\ncase \"$1\" in\n--version) echo 'asaroton {name}' ;;\n"
            f"migration-versions) echo '{history}' ;;\n*) exit 2 ;;\nesac\n").encode()


def dump(day):
    return f"schema-40-202601{day:02}T120000Z-abcdefgh.dump"


class DumpRetention(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dumps = self.root / "incoming/backups"
        self.dumps.mkdir(parents=True, mode=0o700)
        (self.root / "asaroton").write_bytes(release("old"))
        self.configure("")

    def configure(self, extra):
        (self.root / "config").write_text(CONFIG + extra + "\n")

    def put(self, name, days):
        path = self.dumps / name
        path.write_text("archive")
        then = time.time() - days * 86400
        os.utime(path, (then, then))
        return name

    def deploy(self, blob, expected=0):
        proc = subprocess.run(
            ["bash", RECEIVER, "deploy", hashlib.sha256(blob).hexdigest(), "backup-v1"], input=blob,
            env={"PATH": os.defpath, "WORK": str(self.root),
                 "ASAROTON_DEPLOY_CONF": str(self.root / "config")},
            capture_output=True, timeout=25)
        output = (proc.stdout + proc.stderr).decode()
        self.assertEqual(proc.returncode, expected, output)
        return output

    def left(self):
        return {p.name for p in self.dumps.iterdir()}

    def test_all_stay_when_nothing_is_set(self):
        names = {self.put(dump(1), 900), self.put(dump(2), 800)}
        self.deploy(release("new"))
        self.assertEqual(self.left(), names)

    def test_old_ones_go_and_other_files_stay(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        self.put(dump(1), 90)
        self.put(dump(2), 31)
        self.put(".schema-40-20260103T120000Z-abcdefgh", 31)
        stay = {self.put(dump(4), 29), self.put(dump(5), 1),
                self.put(".schema-40-20260106T120000Z-abcdefgh", 1),
                self.put("before-the-move.dump", 400), self.put("schema-40.dump", 400)}
        (self.dumps / dump(7)).mkdir()
        output = self.deploy(release("new"))
        self.assertEqual(self.left(), stay | {dump(7)})
        self.assertIn("Removed 3 pre-upgrade database dump(s)", output)

    def test_the_newest_stays_however_old(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        self.put(dump(1), 400)
        newest = self.put(dump(2), 399)
        self.deploy(release("new"))
        self.assertEqual(self.left(), {newest})

    def test_the_dump_of_this_deploy_counts_as_the_newest(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        self.put(dump(1), 31)
        self.deploy(release("new", "1,2"))
        name, = self.left()
        self.assertTrue(name.startswith("schema-1-"), name)

    def test_the_same_binary_again_removes_them_too(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        self.put(dump(1), 31)
        newest = self.put(dump(2), 2)
        self.deploy(release("old"))
        self.assertEqual(self.left(), {newest})

    def test_none_go_after_a_failed_deploy(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        names = {self.put(dump(1), 90), self.put(dump(2), 80)}
        (self.root / "unhealthy").touch()
        self.deploy(release("new"), expected=2)
        self.assertEqual(self.left(), names)

    def test_a_setting_that_is_no_number_of_days_removes_nothing(self):
        names = {self.put(dump(1), 900), self.put(dump(2), 800)}
        for number, value in enumerate(("0", "-1", "30d", "'1 2'", "0x10", "100000")):
            with self.subTest(value):
                self.configure(f"BACKUP_KEEP_DAYS={value}")
                self.assertIn("no dumps removed", self.deploy(release(f"new{number}")))
                self.assertEqual(self.left(), names)

    def test_a_directory_that_others_can_use_is_left_alone(self):
        self.configure("BACKUP_KEEP_DAYS=30")
        names = {self.put(dump(1), 90), self.put(dump(2), 80)}
        self.dumps.chmod(0o755)
        self.assertIn("no dumps removed", self.deploy(release("new")))
        self.assertEqual(self.left(), names)


if __name__ == "__main__":
    unittest.main()
