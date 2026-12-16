"""Check resource ownership during two-server lab setup and teardown."""
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
# No messages are signed during lab setup.
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class PairLab(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(tempfile, "tempdir", str(self.work)))
        self.enterContext(patch.object(fedlab, "BINARY", __file__))
        self.enterContext(patch.object(fedlab, "DATABASE", "pair"))
        self.enterContext(patch.object(fedlab, "KEEP", False))
        self.enterContext(patch.object(fedlab, "free_port", side_effect=range(25000, 26000)))
        self.start = self.enterContext(patch.object(fedlab.Homeserver, "start", autospec=True))
        self.create = self.enterContext(patch.object(fedlab, "psql"))
        self.drop = self.enterContext(patch.object(fedlab, "drop_database"))


class PairSetup(PairLab):
    def fail_create(self, index):
        statements = [f"CREATE DATABASE pair_hs{n}" for n in range(1, index + 1)]
        error = subprocess.CalledProcessError(1, ["psql", "-c", statements[-1]])
        self.create.side_effect = [None] * (index - 1) + [error]
        scenario = Mock()
        output = io.StringIO()
        with redirect_stdout(output), self.assertRaises(subprocess.CalledProcessError) as raised:
            fedlab.run_pair(scenario)
        self.assertIs(raised.exception, error)
        self.assertEqual(self.create.call_args_list, [call(sql) for sql in statements])
        self.start.assert_not_called()
        scenario.assert_not_called()
        return output.getvalue()

    def test_existing_first_database(self):
        self.fail_create(1)
        self.drop.assert_not_called()
        self.assertEqual(list(self.work.iterdir()), [])

    def test_existing_second_database(self):
        self.fail_create(2)
        self.drop.assert_called_once_with("pair_hs1")
        self.assertEqual(list(self.work.iterdir()), [])

    def test_stop_error_still_stops_both_and_reports_owned_resources(self):
        for index, primary_url in ((0, None), (1, None), (0, "mysql://localhost/sync_primary")):
            with self.subTest(index=index, primary_url=primary_url):
                scenario = Mock()
                output = io.StringIO()
                error = RuntimeError("stop failed")
                results = [None, None]
                results[index] = error
                with (
                    patch.object(fedlab.Homeserver, "stop", autospec=True, side_effect=results) as stop,
                    redirect_stdout(output),
                    self.assertRaises(RuntimeError) as raised,
                ):
                    fedlab.run_pair(scenario, primary_storage_url=primary_url)
                self.assertIs(raised.exception, error)
                first, peer = scenario.call_args.args
                self.assertEqual(stop.call_args_list, [call(first), call(peer)])
                self.drop.assert_not_called()
                report = output.getvalue()
                for hs in (first, peer):
                    self.assertTrue(Path(hs.work).is_dir())
                    self.assertIn(str(hs.work), report)
                self.assertIn("pair_hs2", report)
                if primary_url is None:
                    self.assertIn("pair_hs1", report)
                else:
                    self.assertNotIn("pair_hs1", report)
                    self.assertNotIn(primary_url, report)

    def test_drop_error_still_drops_peer_and_removes_work(self):
        error = OSError("could not launch psql")
        self.drop.side_effect = [error, None]
        with self.assertRaises(OSError) as raised:
            fedlab.run_pair(Mock())
        self.assertIs(raised.exception, error)
        self.assertEqual(self.drop.call_args_list, [call("pair_hs1"), call("pair_hs2")])
        self.assertEqual(list(self.work.iterdir()), [])

    def assert_restore_rejected(self, first):
        with patch.object(subprocess, "run") as run, self.assertRaises(RuntimeError):
            first.create_restore_database()
        run.assert_not_called()

    def test_sqlite_primary_owns_its_file_and_only_creates_the_postgres_peer(self):
        def verify(first, peer):
            self.assert_restore_rejected(first)
            self.assertEqual(first.sqlite_file.parent, Path(first.work))
            self.assertEqual(first.sqlite_file.stat().st_mode & 0o777, 0o600)
            self.assertIsNone(peer.sqlite_file)
            self.assertEqual(first.peers, [peer])
            self.assertEqual(peer.peers, [first])

        with redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
            fedlab.run_pair(verify, sqlite_primary=True)
        self.assertEqual(exit_status.exception.code, 0)
        self.create.assert_called_once_with("CREATE DATABASE pair_hs2")
        self.drop.assert_called_once_with("pair_hs2")
        self.assertEqual(list(self.work.iterdir()), [])

    def test_caller_supplied_primary_only_manages_postgres_for_the_peer(self):
        def verify(first, peer):
            self.assert_restore_rejected(first)
            self.assertEqual(first.storage_url, "mysql://localhost/sync_primary")
            self.assertIsNone(first.sqlite_file)
            self.assertIsNone(peer.storage_url)

        with redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
            fedlab.run_pair(verify, primary_storage_url="mysql://localhost/sync_primary")
        self.assertEqual(exit_status.exception.code, 0)
        self.create.assert_called_once_with("CREATE DATABASE pair_hs2")
        self.drop.assert_called_once_with("pair_hs2")
        self.assertEqual(list(self.work.iterdir()), [])

    def test_keep_reports_only_owned_resources(self):
        with patch.object(fedlab, "KEEP", True):
            output = self.fail_create(2)
        self.drop.assert_not_called()
        self.assertIn("pair_hs1", output)
        self.assertNotIn("pair_hs2", output)
        kept = list(self.work.iterdir())
        self.assertTrue(kept)
        for directory in kept:
            self.assertIn(str(directory), output)


class PostgresRestore(PairLab):
    databases = ("pair_hs1", "pair_hs2", "pair_hs1_restored")

    def setUp(self):
        super().setUp()
        with patch.dict(sys.modules, {"fedlab": fedlab}):
            import storagesynctest
        self.lab = storagesynctest.run_postgres
        self.enterContext(patch.object(fedlab, "ADMIN_DB", "postgresql://localhost/test"))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.stop = self.enterContext(patch.object(fedlab.Homeserver, "stop", autospec=True))
        self.enterContext(patch.object(storagesynctest, "run", self.restart))
        self.enterContext(patch.object(subprocess, "run", self.postgres))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.fail_at = None

    def restart(self, server, peer, *, restore):
        server.stop()
        restore(server)
        server.start()
        self.assertEqual(server.database, self.databases[2])

    def postgres(self, command, *, check):
        self.assertTrue(check)
        if command[0] == "pg_dump":
            self.archive = Path(command[command.index("--file") + 1])
            self.archive.write_bytes(b"dump")
        elif command[0] == "createdb":
            self.assertEqual(command, ["createdb", "--maintenance-db", fedlab.ADMIN_DB, self.databases[2]])
        else:
            self.assertEqual(command[0], "pg_restore")
            self.assertEqual(Path(command[-1]), self.archive)
        if command[0] == self.fail_at:
            raise subprocess.CalledProcessError(1, command)

    def assert_retained(self):
        self.drop.assert_not_called()
        self.assertTrue(self.archive.is_file())
        self.assertEqual(len(list(self.work.iterdir())), 2)
        for database in self.databases:
            self.assertIn(database, self.output.getvalue().split())

    def test_stop_error_keeps_restored_database(self):
        error = RuntimeError("stop failed after restore")
        self.stop.side_effect = [None, error, None]
        with self.assertRaises(RuntimeError) as raised:
            self.lab()
        self.assertIs(raised.exception, error)
        self.assertEqual(self.stop.call_count, 3)
        self.assert_retained()

    def test_failed_check_keeps_restored_database(self):
        self.start.side_effect = lambda hs: fedlab.check(hs.database != self.databases[2], "restart fixture")
        with self.assertRaises(SystemExit) as exited:
            self.lab()
        self.assertEqual(exited.exception.code, 1)
        self.assert_retained()

    def test_keep_reports_all_three_databases(self):
        with patch.object(fedlab, "KEEP", True), self.assertRaises(SystemExit) as exited:
            self.lab()
        self.assertEqual(exited.exception.code, 0)
        self.assert_retained()

    def test_success_drops_all_three_databases(self):
        with self.assertRaises(SystemExit) as exited:
            self.lab()
        self.assertEqual(exited.exception.code, 0)
        self.assertCountEqual(self.drop.call_args_list, [call(db) for db in self.databases])
        self.assertEqual(list(self.work.iterdir()), [])

    def test_failed_restore_drops_only_created_databases(self):
        for command, owned in (("createdb", self.databases[:2]), ("pg_restore", self.databases)):
            with self.subTest(command=command):
                self.fail_at = command
                self.drop.reset_mock()
                with self.assertRaises(subprocess.CalledProcessError) as raised:
                    self.lab()
                self.assertEqual(raised.exception.cmd[0], command)
                self.assertCountEqual(self.drop.call_args_list, [call(db) for db in owned])
                self.assertEqual(list(self.work.iterdir()), [])


class BackfillSetup(PairLab):
    def setUp(self):
        super().setUp()
        self.stop = self.enterContext(patch.object(fedlab.Homeserver, "stop", autospec=True))
        self.listen = self.enterContext(patch.object(fedlab, "lab_http_server"))
        self.listen.return_value.server_address = ("127.0.0.1", 20000)
        self.thread = self.enterContext(patch.object(fedlab.threading, "Thread"))
        # Import after patching so direct imports get the same fakes.
        with patch.dict(sys.modules, {"fedlab": fedlab}):
            sys.modules.pop("backfillordertest", None)
            import backfillordertest
        self.main = backfillordertest.main
        self.run_scenario = self.enterContext(patch.object(backfillordertest, "run"))

    def assert_cleaned(self, databases):
        self.assertCountEqual(self.drop.call_args_list, [call(db) for db in databases])
        self.assertEqual(list(self.work.iterdir()), [])

    def test_existing_second_database(self):
        error = subprocess.CalledProcessError(1, ["psql"])
        self.create.side_effect = [None, error]
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self.main()
        self.assertIs(raised.exception, error)
        self.assertEqual(self.create.call_args_list,
                         [call("CREATE DATABASE pair_hs1"), call("CREATE DATABASE pair_hs2")])
        self.start.assert_not_called()
        self.run_scenario.assert_not_called()
        self.assert_cleaned(["pair_hs1"])

    def test_peer_setup_failure(self):
        self.listen.side_effect = OSError("mock listener failed")
        with self.assertRaises(OSError):
            self.main()
        self.start.assert_not_called()
        self.run_scenario.assert_not_called()
        self.assert_cleaned(["pair_hs1", "pair_hs2"])

    def test_both_servers_start_with_the_same_mock(self):
        unused = Mock(server_address=("127.0.0.1", 30000))
        chosen = self.listen.return_value
        self.listen.side_effect = [unused, chosen]
        started = []
        self.start.side_effect = lambda hs: started.append((hs, list(hs.peers)))

        def verify(first, second):
            bad = second.peers[-1]
            self.assertCountEqual(started, [(first, [second, bad]), (second, [first, bad])])
            self.assertEqual(bad.destination, second.name)
            self.assertIs(bad.httpd, chosen)
            self.assertLess(bad.name, second.name)

        self.run_scenario.side_effect = verify
        with redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
            self.main()
        self.assertEqual(exit_status.exception.code, 0)
        self.run_scenario.assert_called_once()
        unused.server_close.assert_called_once_with()
        self.thread.assert_called_once_with(target=chosen.serve_forever, daemon=True)
        self.thread.return_value.start.assert_called_once_with()
        self.assertCountEqual(self.stop.call_args_list, [call(hs) for hs, _ in started])
        self.assert_cleaned(["pair_hs1", "pair_hs2"])

    def test_no_earlier_name_uses_last_listener(self):
        listeners = [Mock(server_address=("127.0.0.1", port)) for port in range(30000, 30051)]
        self.listen.side_effect = listeners
        with redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
            self.main()
        self.assertEqual(exit_status.exception.code, 0)
        for unused in listeners[:-1]:
            unused.server_close.assert_called_once_with()
        self.thread.assert_called_once_with(target=listeners[-1].serve_forever, daemon=True)
        self.run_scenario.assert_called_once()
        self.assert_cleaned(["pair_hs1", "pair_hs2"])


if __name__ == "__main__":
    unittest.main()
