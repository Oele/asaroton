"""Check the lab's storage backend switch (ASAROTON_LAB_BACKEND) without starting servers."""
import io
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))
with patch.dict(sys.modules, {"nacl.signing": Mock()}), patch.dict(os.environ, {"ASAROTON_LAB_BACKEND": ""}):
    import fedlab
import mysql_lab


class Selection(unittest.TestCase):
    def load(self, backend):
        code = (f"import sys; from unittest.mock import Mock; sys.modules['nacl.signing'] = Mock(); "
                f"sys.path.insert(0, {str(SCRIPTS)!r}); import fedlab; print(fedlab.BACKEND, fedlab.SQL_TRUE)")
        env = {**os.environ, "ASAROTON_LAB_BACKEND": backend}
        return subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True)

    def test_default_is_postgres(self):
        self.assertEqual(fedlab.BACKEND, "postgres")
        self.assertEqual((fedlab.SQL_TRUE, fedlab.SQL_FALSE), ("t", "f"))

    def test_known_backends(self):
        for backend, true in (("postgres", "t"), ("sqlite", "1"), ("mysql", "1")):
            with self.subTest(backend=backend):
                done = self.load(backend)
                self.assertEqual(done.stdout.split(), [backend, true], done.stderr)

    def test_unknown_backend_stops(self):
        done = self.load("oracle")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("ASAROTON_LAB_BACKEND='oracle'", done.stderr)


class Markers(unittest.TestCase):
    def test_postgres_runs_everything(self):
        with redirect_stdout(io.StringIO()) as out:
            fedlab.postgres_only("triggers")
            self.assertTrue(fedlab.on_postgres("lock check"))
        self.assertEqual(out.getvalue(), "")

    def test_other_backends_skip_loudly(self):
        for backend in ("sqlite", "mysql"):
            with self.subTest(backend=backend), patch.object(fedlab, "BACKEND", backend):
                with redirect_stdout(io.StringIO()) as out:
                    self.assertFalse(fedlab.on_postgres("lock check"))
                    with self.assertRaises(SystemExit) as exited:
                        fedlab.postgres_only("triggers")
                self.assertEqual(exited.exception.code, fedlab.SKIPPED)
                self.assertNotEqual(fedlab.SKIPPED, 0)
                self.assertEqual(out.getvalue().splitlines(), [
                    f"skip (postgres-only on {backend}): lock check",
                    f"SKIP postgres-only on {backend}: triggers",
                ])


class Storage(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(fedlab, "_lab_servers", {}))
        self.enterContext(patch.object(fedlab, "DATABASE", "lab_db"))
        self.enterContext(patch.object(fedlab, "free_port", side_effect=range(25000, 26000)))
        self.psql = self.enterContext(patch.object(fedlab, "psql"))

    def server(self):
        return fedlab.Homeserver(str(self.work), [], database="lab_db")

    def test_postgres_creates_a_database(self):
        hs = self.server()
        self.assertEqual(fedlab.create_storage(hs, "lab_db"), "lab_db")
        self.psql.assert_called_once_with("CREATE DATABASE lab_db")
        self.assertIsNone(hs.sqlite_file)
        self.assertIsNone(hs.storage_url)

    def test_sqlite_file_goes_with_the_work_directory(self):
        hs = self.server()
        with patch.object(fedlab, "BACKEND", "sqlite"):
            self.assertIsNone(fedlab.create_storage(hs, "lab_db"))
            self.assertEqual(hs.sqlite_file, self.work / "homeserver.sqlite")
            self.assertEqual(hs.sqlite_file.stat().st_mode & 0o777, 0o600)
            self.psql.assert_not_called()
            with sqlite3.connect(hs.sqlite_file) as db:
                db.execute("CREATE TABLE t (b INTEGER, s TEXT, x BLOB)")
                db.execute("INSERT INTO t VALUES (1, NULL, x'00ff'), (0, 'a\tb', NULL)")
            self.assertEqual(fedlab.query("SELECT b, s, x FROM t ORDER BY b"),
                             [["0", "a\tb", ""], ["1", "", "\\x00ff"]])
            # Several statements run as a script, which gives no rows.
            self.assertEqual(hs.query("UPDATE t SET b = 2 WHERE b = 0; DELETE FROM t WHERE b = 1"), [])
            self.assertEqual(hs.query("SELECT b FROM t"), [["2"]])

    def test_mysql_database_in_the_shared_server(self):
        db = Mock(spec=mysql_lab.Mysql)
        db.url.return_value = "mysql://root@localhost/lab_db?socket=s"
        db.command.side_effect = lambda *args: ["mysql-client", *args]
        hs = self.server()
        with patch.object(fedlab, "BACKEND", "mysql"), patch.object(fedlab, "_mysql", db):
            self.assertEqual(fedlab.create_storage(hs, "lab_db"), "lab_db")
            db.sql.assert_called_once_with("CREATE DATABASE `lab_db`")
            self.assertEqual(hs.storage_url, "mysql://root@localhost/lab_db?socket=s")
            # The first query makes the views, in a database beside the server's own.
            db.sql.return_value = "users\tid\t0\nusers\tuser_id\t0\nusers\tuser_hash\t1"
            output = "1\tNULL\ta\\tb\\\\c\n0\tx\\ny\t\n"
            with patch.object(subprocess, "run", return_value=Mock(stdout=output, returncode=0)) as run:
                rows = fedlab.query("SELECT 1")
                fedlab.query("SELECT 2")
            self.assertEqual(rows, [["1", "", "a\tb\\c"], ["0", "x\ny", ""]])
            views, first, second = run.call_args_list
            self.assertIn("`lab_db_rows`", views.kwargs["input"])
            self.assertEqual(first.args[0][:4], ["mysql-client", "mysql", "-N", "-B"])
            self.assertEqual(first.args[0][-1], "lab_db_rows")
            self.assertEqual([first.kwargs["input"], second.kwargs["input"]], ["SELECT 1", "SELECT 2"])
            with patch.object(subprocess, "run", return_value=Mock(returncode=1, stderr="ERROR 1146")):
                self.assertRaisesRegex(RuntimeError, "ERROR 1146", fedlab.query, "SELECT 3")
            self.assertTrue(fedlab.drop_database("lab_db"))
            db.sql.assert_called_with("DROP DATABASE IF EXISTS `lab_db_rows`; DROP DATABASE IF EXISTS `lab_db`")

    def test_shared_mysql_needs_both_names(self):
        with patch.dict(os.environ, {"ASAROTON_LAB_MYSQL_CONTAINER": "", "ASAROTON_LAB_MYSQL_SOCKET": ""}):
            self.assertIsNone(mysql_lab.shared_mysql())
        with patch.dict(os.environ, {"ASAROTON_LAB_MYSQL_CONTAINER": "c", "ASAROTON_LAB_MYSQL_SOCKET": ""}):
            with self.assertRaises(SystemExit):
                mysql_lab.shared_mysql()
        with patch.dict(os.environ, {"ASAROTON_LAB_MYSQL_CONTAINER": "c", "ASAROTON_LAB_MYSQL_SOCKET": "/s/my sql.sock"}):
            db = mysql_lab.shared_mysql()
        self.assertEqual(db.command("mysql")[:4], ["docker", "exec", "-i", "c"])
        self.assertEqual(db.url("x"), "mysql://root@localhost/x?socket=%2Fs%2Fmy%20sql.sock&ssl-mode=DISABLED")


if __name__ == "__main__":
    unittest.main()
