"""A lab fails when its server says that a check of its own did not hold."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class OwnChecks(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.failures = self.enterContext(patch.object(fedlab, "failures", []))
        self.hs = fedlab.Homeserver.__new__(fedlab.Homeserver)
        self.hs.log = str(self.work / "server.log")
        self.hs.proc = Mock()

    def test_a_quiet_server_stops(self):
        Path(self.hs.log).write_text("INFO asaroton: listening\nERROR asaroton: something else\n")
        self.hs.stop()
        self.assertIsNone(self.hs.proc)
        self.assertEqual(self.failures, [])

    def test_the_lab_fails_once_the_server_is_stopped(self):
        for text in fedlab.OWN_CHECK_FAILED:
            with self.subTest(text):
                self.hs.proc = Mock()
                Path(self.hs.log).write_text(f"INFO asaroton: listening\nERROR asaroton: {text} room_id=!a:b\n")
                with self.assertRaisesRegex(RuntimeError, "a check of the server itself failed"):
                    self.hs.stop()
                self.assertIsNone(self.hs.proc)
                self.assertTrue(self.failures)

    def test_the_server_says_it_in_these_words(self):
        sources = "".join(path.read_text() for path in ROOT.glob("crates/asaroton-*/src/**/*.rs"))
        for text in fedlab.OWN_CHECK_FAILED:
            self.assertIn(f'"{text}"', sources)


if __name__ == "__main__":
    unittest.main()
