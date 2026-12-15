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
# The lab's mock peers need PyNaCl for signing. Database setup uses no peers.
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class PairSetup(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(tempfile, "tempdir", str(self.work)))
        self.enterContext(patch.object(fedlab, "BINARY", __file__))
        self.enterContext(patch.object(fedlab, "DATABASE", "pair"))
        self.enterContext(patch.object(fedlab, "KEEP", False))
        self.enterContext(patch.object(fedlab, "free_port", return_value=25000))
        self.start = self.enterContext(patch.object(fedlab.Homeserver, "start"))
        self.create = self.enterContext(patch.object(fedlab, "psql"))
        self.drop = self.enterContext(patch.object(fedlab, "drop_database"))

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

    def test_sqlite_primary_owns_its_file_and_only_creates_the_postgres_peer(self):
        def verify(first, peer):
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


if __name__ == "__main__":
    unittest.main()
