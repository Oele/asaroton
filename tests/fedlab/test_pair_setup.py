"""Check which resources a two-server lab owns when database creation fails."""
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
