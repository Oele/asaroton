"""Verify that the SQLite pilot's upgrade snapshot is a standalone recovery point."""

import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path


BACKUP = Path(__file__).resolve().parents[2] / "scripts/sqlite-backup.py"


class SQLiteBackup(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.source = self.root / "source #1?.sqlite"
        self.archive = self.root / "pre-upgrade.sqlite"

    def backup(self):
        return subprocess.run(
            [sys.executable, "-I", str(BACKUP), str(self.source), str(self.archive)],
            capture_output=True, text=True, timeout=15,
        )

    def test_restore_with_committed_data_still_in_wal(self):
        with closing(sqlite3.connect(self.source)) as live:
            live.execute("PRAGMA journal_mode=WAL")
            live.execute("PRAGMA wal_autocheckpoint=0")
            live.executescript(
                "CREATE TABLE _sqlx_migrations(version INTEGER PRIMARY KEY, success INTEGER);"
                "INSERT INTO _sqlx_migrations VALUES(1,1);"
                "CREATE TABLE events(event_id TEXT PRIMARY KEY);"
            )
            live.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            live.execute("INSERT INTO events VALUES('$before-upgrade')")
            live.commit()
            self.assertGreater(Path(str(self.source) + "-wal").stat().st_size, 0)
            # A rolled back or uncommitted write does not belong in the snapshot.
            live.execute("INSERT INTO events VALUES('$never-committed')")
            result = self.backup()
            self.assertEqual(result.returncode, 0, result.stderr)
            live.rollback()
            live.execute("DELETE FROM events")
            live.execute("INSERT INTO _sqlx_migrations VALUES(2,1)")
            live.commit()
            retry = self.backup()
            self.assertNotEqual(retry.returncode, 0, retry.stdout)

        self.assertEqual(self.archive.stat().st_mode & 0o777, 0o600)
        self.assertFalse(Path(str(self.archive) + "-wal").exists())
        with closing(sqlite3.connect(self.archive.as_uri() + "?immutable=1", uri=True)) as restored:
            self.assertEqual(restored.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertEqual(restored.execute("SELECT version FROM _sqlx_migrations").fetchall(), [(1,)])
            self.assertEqual(restored.execute("SELECT event_id FROM events").fetchall(), [("$before-upgrade",)])

    def test_failures_leave_no_recovery_point_or_temporary_files(self):
        for contents in (None, b"", b"invalid database"):
            with self.subTest(contents=contents):
                if contents is not None:
                    self.source.write_bytes(contents)
                result = self.backup()
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.archive.exists())
                self.assertEqual(list(self.root.glob(".sqlite-backup-*")), [])
                if contents is None:
                    self.assertFalse(self.source.exists())


if __name__ == "__main__":
    unittest.main()
