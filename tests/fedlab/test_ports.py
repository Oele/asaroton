"""Check port selection without opening a listening socket."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class LabPorts(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(fedlab, "_assigned_ports", set(), create=True))
        self.choose = self.enterContext(patch.object(fedlab.random, "randrange"))
        socket = self.enterContext(patch.object(fedlab.socket, "socket"))
        self.bind = socket.return_value.__enter__.return_value.bind

    def test_repeated_candidate_is_not_assigned_twice(self):
        self.choose.side_effect = [21000, 21000, 21001]
        self.assertEqual(fedlab.free_port(), 21000)
        self.assertEqual(fedlab.free_port(), 21001)

    def test_busy_port_can_be_used_once_it_becomes_available(self):
        self.choose.side_effect = [21000, 21001, 21000]
        self.bind.side_effect = [OSError("address in use"), None, None]
        self.assertEqual(fedlab.free_port(), 21001)
        self.assertEqual(fedlab.free_port(), 21000)

    def test_exhausted_range_stops_within_retry_limit(self):
        with patch.object(fedlab, "LAB_PORTS", range(21000, 21001)):
            self.choose.side_effect = [21000] * 501
            self.assertEqual(fedlab.free_port(), 21000)
            with self.assertRaisesRegex(SystemExit, "no free port"):
                fedlab.free_port()


if __name__ == "__main__":
    unittest.main()
