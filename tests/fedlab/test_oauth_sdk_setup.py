"""Verify that the OAuth SDK lab only removes storage after a successful stop."""
import io
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}), patch("ssl.create_default_context"):
    import fedlab
    import oauthsdktest as lab


class OAuthSDKSetup(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(tempfile, "tempdir", str(self.root)))
        self.enterContext(patch.dict(os.environ, {"LITHOSTROTON_SDK_CHECK": sys.executable}))
        self.enterContext(patch.object(fedlab, "BINARY", sys.executable))
        self.enterContext(patch.object(fedlab, "ADMIN_DB", "postgresql://localhost/test"))
        self.enterContext(patch.object(fedlab, "DATABASE", "sdk_lab_db"))
        self.enterContext(patch.object(subprocess, "Popen", side_effect=AssertionError("unexpected process")))
        self.enterContext(patch.object(lab.ssl, "create_default_context"))
        self.issue = self.enterContext(patch.object(lab, "issue_certificate", side_effect=self.certificate))
        self.hs = self.enterContext(patch.object(fedlab, "Homeserver")).return_value
        self.hs.url = "https://127.0.0.1:25000"
        self.hs.database = fedlab.DATABASE
        self.create = self.enterContext(patch.object(fedlab, "psql"))
        self.drop = self.enterContext(patch.object(fedlab, "drop_database", return_value=True))
        self.sdk = self.enterContext(patch.object(lab, "check_sdk"))

    def certificate(self, work):
        self.key = work / "server.key"
        self.key.touch()
        return work / "ca.pem", work / "server.pem", self.key

    def assert_cleaned(self):
        self.hs.stop.assert_called_once_with()
        self.drop.assert_called_once_with(self.hs.database)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_success(self):
        lab.main()
        self.create.assert_called_once_with("CREATE DATABASE sdk_lab_db")
        self.hs.start.assert_called_once_with()
        self.sdk.assert_called_once()
        self.assert_cleaned()

    def test_stop_error_keeps_and_reports_storage(self):
        error = RuntimeError("stop failed")
        self.hs.stop.side_effect = error
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output), self.assertRaises(RuntimeError) as raised:
            lab.main()
        self.assertIs(raised.exception, error)
        self.hs.stop.assert_called_once_with()
        self.drop.assert_not_called()
        self.assertTrue(self.key.is_file())
        self.assertIn(str(self.key.parent), output.getvalue())
        self.assertIn(self.hs.database, output.getvalue())

    def test_start_error_still_stops_and_cleans_up(self):
        self.hs.start.side_effect = RuntimeError("start failed")
        with self.assertRaisesRegex(RuntimeError, "start failed"):
            lab.main()
        self.sdk.assert_not_called()
        self.assert_cleaned()

    def test_database_collision_leaves_existing_database_alone(self):
        self.create.side_effect = subprocess.CalledProcessError(1, ["psql"])
        with self.assertRaises(subprocess.CalledProcessError):
            lab.main()
        self.hs.start.assert_not_called()
        self.drop.assert_not_called()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_certificate_error_removes_work_directory(self):
        self.issue.side_effect = SystemExit("certificate failed")
        with self.assertRaisesRegex(SystemExit, "certificate failed"):
            lab.main()
        self.create.assert_not_called()
        self.drop.assert_not_called()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_drop_failure_fails_otherwise_successful_run(self):
        self.drop.return_value = False
        with self.assertRaisesRegex(SystemExit, self.hs.database):
            lab.main()
        self.sdk.assert_called_once()
        self.assert_cleaned()

    def test_drop_failure_preserves_sdk_error(self):
        self.drop.return_value = False
        error = SystemExit("SDK failed")
        self.sdk.side_effect = error
        with self.assertRaises(SystemExit) as raised:
            lab.main()
        self.assertIs(raised.exception, error)
        self.assert_cleaned()


if __name__ == "__main__":
    unittest.main()
