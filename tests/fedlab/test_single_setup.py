"""Check resource ownership in the single-server lab entry points."""
import atexit
import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class SingleSetup(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(tempfile, "tempdir", str(self.work)))
        self.enterContext(patch.object(sys, "argv", ["scenario.py", "--option"]))
        self.enterContext(patch.object(fedlab, "BINARY", __file__))
        self.enterContext(patch.object(fedlab, "DATABASE", "single_lab_db"))
        self.enterContext(patch.object(fedlab, "KEEP", False))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.enterContext(patch.object(fedlab, "Peer"))
        self.hs = self.enterContext(patch.object(fedlab, "Homeserver")).return_value
        self.hs.url = "http://127.0.0.1:25000"
        self.create = self.enterContext(patch.object(fedlab, "psql"))
        self.drop = self.enterContext(patch.object(fedlab, "drop_database"))
        self.at_exit = self.enterContext(patch.object(atexit, "register"))
        self.scenario = Mock()

    def run_lab(self):
        fedlab.run_lab(["peer"], self.scenario)

    def run_exit_cleanup(self):
        self.at_exit.assert_called_once()
        cleanup, *args = self.at_exit.call_args.args
        cleanup(*args, **self.at_exit.call_args.kwargs)

    def check_database_collision(self, run, keep=False):
        sql = "CREATE DATABASE single_lab_db"
        error = subprocess.CalledProcessError(1, ["psql", "-c", sql])
        self.create.side_effect = error
        output = io.StringIO()
        with (patch.object(fedlab, "KEEP", keep), redirect_stdout(output),
              self.assertRaises(subprocess.CalledProcessError) as raised):
            run()
        self.assertIs(raised.exception, error)
        self.create.assert_called_once_with(sql)
        self.drop.assert_not_called()
        self.hs.start.assert_not_called()
        self.scenario.assert_not_called()
        directories = list(self.work.iterdir())
        if keep:
            self.assertNotIn("single_lab_db", output.getvalue())
            for directory in directories:
                self.assertIn(str(directory), output.getvalue())
        else:
            self.assertEqual(directories, [])

    def test_run_lab_database_collision(self):
        self.check_database_collision(self.run_lab)

    def test_serve_url_database_collision(self):
        self.check_database_collision(fedlab.serve_url)

    def test_run_lab_keep_on_collision(self):
        self.check_database_collision(self.run_lab, keep=True)

    def test_serve_url_keep_on_collision(self):
        self.check_database_collision(fedlab.serve_url, keep=True)

    def test_serve_url_uses_external_server(self):
        sys.argv[1:] = ["https://example.test/", "--option", "--keep"]
        self.assertEqual(fedlab.serve_url(), "https://example.test")
        self.assertEqual(sys.argv[1:], ["https://example.test/", "--option"])
        self.create.assert_not_called()
        self.hs.start.assert_not_called()
        self.at_exit.assert_not_called()
        self.assertEqual(list(self.work.iterdir()), [])

    def test_serve_url_keeps_server_until_exit(self):
        self.assertEqual(fedlab.serve_url(), self.hs.url)
        self.assertEqual(sys.argv[1:], [self.hs.url, "--option"])
        self.hs.start.assert_called_once()
        self.hs.stop.assert_not_called()
        self.create.assert_called_once_with("CREATE DATABASE single_lab_db")
        self.drop.assert_not_called()
        self.assertTrue(list(self.work.iterdir()))
        self.run_exit_cleanup()
        self.hs.stop.assert_called_once()
        self.drop.assert_called_once_with("single_lab_db")
        self.assertEqual(list(self.work.iterdir()), [])

    def check_failed_stop(self, run):
        error = RuntimeError("stop failed")
        self.hs.stop.side_effect = error
        output = io.StringIO()
        with redirect_stdout(output), self.assertRaises(RuntimeError) as raised:
            run()
        self.assertIs(raised.exception, error)
        self.hs.stop.assert_called_once()
        self.drop.assert_not_called()
        directory, = self.work.iterdir()
        self.assertIn(str(directory), output.getvalue())
        self.assertIn("single_lab_db", output.getvalue())

    def test_run_lab_keeps_resources_on_stop_failure(self):
        self.check_failed_stop(self.run_lab)

    def test_serve_url_keeps_resources_on_stop_failure_at_exit(self):
        self.assertEqual(fedlab.serve_url(), self.hs.url)
        self.check_failed_stop(self.run_exit_cleanup)

    def test_drop_failure_still_removes_work_directory(self):
        error = subprocess.CalledProcessError(1, ["dropdb", "single_lab_db"])
        self.drop.side_effect = error
        with redirect_stdout(io.StringIO()), self.assertRaises(subprocess.CalledProcessError) as raised:
            self.run_lab()
        self.assertIs(raised.exception, error)
        self.hs.stop.assert_called_once()
        self.drop.assert_called_once_with("single_lab_db")
        self.assertEqual(list(self.work.iterdir()), [])

    def test_failed_scenario_keeps_database_and_logs(self):
        self.scenario.side_effect = lambda hs, peers: fedlab.check(False, "fixture")
        output = io.StringIO()
        with redirect_stdout(output), self.assertRaises(SystemExit) as exited:
            self.run_lab()
        self.assertEqual(exited.exception.code, 1)
        self.hs.stop.assert_called_once()
        self.drop.assert_not_called()
        self.assertIn("single_lab_db", output.getvalue())
        directory, = self.work.iterdir()
        self.assertIn(str(directory), output.getvalue())


if __name__ == "__main__":
    unittest.main()
