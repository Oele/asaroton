"""Verify ownership of the ACME lab database and Pebble containers."""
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


FIRST, SECOND = "a" * 64, "b" * 64


class AcmeSetup(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(tempfile, "tempdir", str(self.work)))
        self.enterContext(patch.object(fedlab, "BINARY", __file__))
        self.enterContext(patch.object(fedlab, "KEEP", False))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.enterContext(patch.object(fedlab, "Peer"))
        self.enterContext(patch.object(fedlab, "free_port", side_effect=range(25000, 25100)))
        self.enterContext(patch.object(fedlab.Homeserver, "start"))
        self.enterContext(patch.object(fedlab.Homeserver, "stop"))
        self.create = self.enterContext(patch.object(fedlab, "psql"))
        self.drop = self.enterContext(patch.object(fedlab, "drop_database"))
        self.enterContext(patch.object(subprocess, "run", side_effect=self.docker))
        with patch.dict(sys.modules, {"fedlab": fedlab}):
            sys.modules.pop("acmetest", None)
            import acmetest
        self.lab = acmetest
        self.enterContext(patch.object(acmetest.ssl, "create_default_context"))
        self.enterContext(patch.object(acmetest, "wait_for", return_value=True))
        self.scenario = self.enterContext(patch.object(acmetest, "run"))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.ids = iter((FIRST, SECOND))
        self.events = []
        self.error = None

    def docker(self, command, **kwargs):
        program, action, *args = command
        self.assertEqual(program, "docker")
        if action == self.error:
            return subprocess.CompletedProcess(command, 1, "", f"{action} failed")
        output = ""
        if action == "info":
            output = "rootless"
        elif action == "create":
            container = next(self.ids)
            self.events.append(("create", container))
            output = container + "\n"
        elif action == "cp" and args[0].endswith("pebble-config.json"):
            Path(args[1]).write_text('{"pebble": {}}')
        elif action in ("start", "rm"):
            self.events.append((action, args[-1]))
            if action == "start" and self.error in ("bind", "bind-removal") and len(self.events) == 2:
                return subprocess.CompletedProcess(command, 1, "", "bind: address already in use")
            if action == "rm" and self.error == "bind-removal":
                return subprocess.CompletedProcess(command, 1, "", "removal failed")
        return subprocess.CompletedProcess(command, 0, output, "")

    def test_existing_database_is_untouched(self):
        self.create.side_effect = subprocess.CalledProcessError(1, ["psql"])
        with self.assertRaises(subprocess.CalledProcessError):
            self.lab.main()
        self.drop.assert_not_called()
        self.assertEqual(self.events, [])
        self.assertEqual(list(self.work.iterdir()), [])

    def test_keep_does_not_claim_existing_database(self):
        self.create.side_effect = subprocess.CalledProcessError(1, ["psql"])
        with patch.object(fedlab, "KEEP", True), self.assertRaises(subprocess.CalledProcessError):
            self.lab.main()
        self.assertNotIn(fedlab.DATABASE, self.output.getvalue())
        self.drop.assert_not_called()

    def test_existing_container_is_untouched(self):
        self.error = "create"
        with self.assertRaisesRegex(RuntimeError, "create failed"):
            self.lab.main()
        self.assertEqual(self.events, [])
        self.drop.assert_called_once_with(fedlab.DATABASE)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_keep_does_not_claim_existing_container(self):
        self.error = "create"
        with patch.object(fedlab, "KEEP", True), self.assertRaisesRegex(RuntimeError, "create failed"):
            self.lab.main()
        self.assertNotIn(self.lab.CONTAINER, self.output.getvalue())
        self.assertIn(fedlab.DATABASE, self.output.getvalue())
        self.drop.assert_not_called()
        self.assertEqual(self.events, [])

    def test_copy_failure_removes_own_container(self):
        self.error = "cp"
        with self.assertRaisesRegex(RuntimeError, "cp failed"):
            self.lab.main()
        self.assertEqual(self.events, [("create", FIRST), ("rm", FIRST)])
        self.drop.assert_called_once_with(fedlab.DATABASE)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_bad_container_id_never_falls_back_to_name(self):
        self.ids = iter([self.lab.CONTAINER])
        with self.assertRaisesRegex(RuntimeError, "full container ID"):
            self.lab.main()
        self.assertEqual(self.events, [("create", self.lab.CONTAINER)])
        self.drop.assert_called_once_with(fedlab.DATABASE)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_keep_reports_owned_id(self):
        with patch.object(fedlab, "KEEP", True), self.assertRaises(SystemExit) as exited:
            self.lab.main()
        self.assertEqual(exited.exception.code, 0)
        self.assertEqual(self.events, [("create", FIRST), ("start", FIRST)])
        self.assertIn(FIRST, self.output.getvalue())
        self.drop.assert_not_called()

    def test_final_removal_error_still_cleans_storage(self):
        self.error = "rm"
        with self.assertRaisesRegex(RuntimeError, "rm failed"):
            self.lab.main()
        self.scenario.assert_called_once()
        self.drop.assert_called_once_with(fedlab.DATABASE)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_port_retry_removes_each_container_by_id(self):
        self.error = "bind"
        with self.assertRaises(SystemExit) as exited:
            self.lab.main()
        self.assertEqual(exited.exception.code, 0)
        self.assertEqual(self.events, [(action, container) for container in (FIRST, SECOND)
                                      for action in ("create", "start", "rm")])
        self.assertEqual(self.scenario.call_args.args[-1], SECOND)
        self.drop.assert_called_once_with(fedlab.DATABASE)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_port_retry_requires_successful_removal(self):
        self.error = "bind-removal"
        with self.assertRaisesRegex(RuntimeError, "removal failed"):
            self.lab.main()
        self.assertEqual(self.events, [("create", FIRST), ("start", FIRST), ("rm", FIRST)])
        self.scenario.assert_not_called()
        self.drop.assert_called_once_with(fedlab.DATABASE)


if __name__ == "__main__":
    unittest.main()
