"""Rehearse the deploy receiver's database backup with a private PostgreSQL server.

Run as a non-root user with the PostgreSQL server and client tools installed:
    python3 -I tests/deploy/test_upgrade_dump_postgres.py
"""
import hashlib
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


RECEIVER = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-deploy.sh"


def release(version):
    history = "1" if version == 1 else "1,2"
    return (f"#!/bin/sh\ncase \"$1\" in\n"
            f"--version) echo 'asaroton {version}' ;;\n"
            f"migration-versions) echo '{history}' ;;\n*) exit 2 ;;\nesac\n")


class BackupRestore(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        bindir = subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
        self.env = {"PATH": f"{bindir}:{os.defpath}", "PGHOST": tmp.name,
                    "PGUSER": "postgres", "WORK": tmp.name,
                    "ASAROTON_DEPLOY_CONF": str(self.root / "config")}
        cluster = self.root / "pgdata"
        self.run_pg("initdb", "-D", cluster, "--username=postgres", "--no-locale", "--auth=trust")
        self.run_pg("pg_ctl", "-D", cluster, "-l", self.root / "postgres.log",
                    "-o", f"-k {tmp.name} -c listen_addresses=''", "-w", "start")
        self.addCleanup(self.run_pg, "pg_ctl", "-D", cluster, "-m", "immediate", "-w", "stop")
        self.run_pg("createdb", "fixture")
        self.sql("fixture", """
            CREATE TABLE _sqlx_migrations(version bigint primary key, success boolean);
            INSERT INTO _sqlx_migrations VALUES (1, true);
            CREATE TABLE recent_messages(body text);
            INSERT INTO recent_messages VALUES ('before shutdown');
            CREATE TABLE padding AS SELECT md5(i::text) FROM generate_series(1,10000) AS i;
        """)
        (self.root / "asaroton").write_text(release(1))
        (self.root / "asaroton").chmod(0o700)
        (self.root / "config").write_text("""
DB=fixture
BIN="$WORK/asaroton"
LOG="$WORK/log"
INCOMING="$WORK/incoming"
BACKUP_DIR="$WORK/backups"
# Only replace the OS-level user switch in this private, single-user cluster.
runuser() { [[ $1 = -u && $2 = postgres && $3 = -- ]] || return 1; shift 3; "$@"; }
STOP_CMD=fixture_stop
fixture_stop() {
    psql -Xq -v ON_ERROR_STOP=1 fixture -c "INSERT INTO recent_messages VALUES ('last committed message')" &&
        touch "$WORK/stopped"
}
RESTART_CMD=fixture_start
fixture_start() {
    "$BIN" --version >> "$WORK/starts" || return 1
    if [[ $("$BIN" migration-versions) = 1,2 ]]; then
        [[ -f $WORK/stopped ]] || return 1
        psql -Xq -v ON_ERROR_STOP=1 fixture -c "INSERT INTO _sqlx_migrations VALUES (2,true)" || return 1
    fi
    rm -f -- "$WORK/stopped"
}
ACTIVE_CMD='test ! -e "$WORK/stopped"'
RESET_CMD=true
IMAGE_CMD=true
curl() { :; }
HEALTH_TIMEOUT=5
""")

    def run_pg(self, *args):
        return subprocess.run(args, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, check=True, timeout=30)

    def sql(self, db, sql):
        return self.run_pg("psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql).stdout.strip()

    def deploy(self, expected):
        blob = release(2).encode()
        proc = subprocess.run(["bash", RECEIVER, "deploy", hashlib.sha256(blob).hexdigest(),
                               "backup-v1"], input=blob, env=self.env, capture_output=True, timeout=25)
        self.assertEqual(proc.returncode, expected, (proc.stdout + proc.stderr).decode())

    def test_restored_database_contains_the_last_commit_and_pre_upgrade_schema(self):
        self.deploy(0)
        archive, = (self.root / "backups").glob("*.dump")
        self.assertEqual(self.sql("fixture", "SELECT max(version) FROM _sqlx_migrations"), "2")
        self.run_pg("createdb", "restored")
        self.run_pg("pg_restore", "--exit-on-error", "--dbname=restored", archive)
        self.assertEqual(self.sql("restored", "SELECT max(version) FROM _sqlx_migrations"), "1")
        self.assertEqual(self.sql("restored", "SELECT body FROM recent_messages ORDER BY body"),
                         "before shutdown\nlast committed message")
        self.assertEqual(self.sql("restored", "SELECT count(*) FROM padding"), "10000")
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
        self.deploy(0)
        self.assertEqual(list((self.root / "backups").glob("*.dump")), [archive])
        self.assertEqual((self.root / "starts").read_text().splitlines(), ["asaroton 2"])

    def test_truncated_archive_with_readable_catalog_never_starts_a_migration(self):
        good = self.root / "input.dump"
        self.run_pg("pg_dump", "--format=custom", "--file", good, "fixture")
        with good.open("r+b") as archive:
            archive.truncate(good.stat().st_size // 2)
        self.run_pg("pg_restore", "--list", good)
        with (self.root / "config").open("a") as out:
            out.write("DUMP_CMD='cat \"$WORK/input.dump\"'\n")
        self.deploy(1)
        self.assertEqual((self.root / "starts").read_text().splitlines(), ["asaroton 1"])
        self.assertFalse((self.root / "stopped").exists())
        self.assertEqual(self.sql("fixture", "SELECT max(version) FROM _sqlx_migrations"), "1")
        self.assertEqual(list((self.root / "backups").iterdir()), [])


if __name__ == "__main__":
    unittest.main()
