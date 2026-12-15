"""Check port selection without opening a listening socket."""
import errno
import multiprocessing
import socket
import sys
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, Mock, call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedlab


class LabPorts(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(fedlab, "_assigned_ports", set(), create=True))
        self.choose = self.enterContext(patch.object(fedlab.random, "randrange"))
        self.enterContext(patch.object(fedlab, "atexit"))
        self.claim, probe = MagicMock(), MagicMock()
        self.bind = probe.__enter__.return_value.bind

        def make_socket(family=socket.AF_INET, *_):
            return self.claim if family == socket.AF_UNIX else probe

        self.enterContext(patch.object(socket, "socket", make_socket))

    def test_repeated_candidate_is_not_assigned_twice(self):
        self.choose.side_effect = [21000, 21000, 21001]
        self.assertEqual(fedlab.free_port(), 21000)
        self.assertEqual(fedlab.free_port(), 21001)

    def test_http_server_retries_on_the_requested_address(self):
        first, busy, retry = fedlab.LAB_PORTS[:3]
        handler, local, other = Mock(), Mock(), Mock()
        with (patch.object(fedlab, "free_port", side_effect=[first, busy, retry]),
              patch.object(fedlab, "ThreadingHTTPServer") as server):
            server.side_effect = [local, OSError(errno.EADDRINUSE, "busy"), other]
            self.assertIs(fedlab.lab_http_server(handler), local)
            self.assertIs(fedlab.lab_http_server(handler, "127.0.0.2"), other)
        self.assertEqual(server.call_args_list, [
            call(("127.0.0.1", first), handler),
            call(("127.0.0.2", busy), handler),
            call(("127.0.0.2", retry), handler),
        ])

    def test_busy_port_can_be_used_once_it_becomes_available(self):
        self.choose.side_effect = [21000, 21001, 21000]
        self.bind.side_effect = [OSError("address in use"), None, None]
        self.assertEqual(fedlab.free_port(), 21001)
        if sys.platform == "linux":
            self.claim.__exit__.assert_called_once()
        self.assertEqual(fedlab.free_port(), 21000)

    @unittest.skipUnless(sys.platform == "linux", "Linux lab port reservations")
    def test_reserved_port_is_never_probed(self):
        self.choose.side_effect = [21000, 21001]
        self.claim.__enter__.return_value.bind.side_effect = [OSError(errno.EADDRINUSE, "busy"), None]
        self.assertEqual(fedlab.free_port(), 21001)
        self.bind.assert_called_once_with(("127.0.0.1", 21001))

    @unittest.skipUnless(sys.platform == "linux", "Linux lab port reservations")
    def test_unexpected_reservation_error_reaches_caller(self):
        self.claim.__enter__.return_value.bind.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            fedlab.on_lab_port(Mock())
        self.claim.__exit__.assert_called_once()
        self.bind.assert_not_called()

    def test_exhausted_range_stops_within_retry_limit(self):
        with patch.object(fedlab, "LAB_PORTS", range(21000, 21001)):
            self.choose.side_effect = [21000] * 501
            self.assertEqual(fedlab.free_port(), 21000)
            with self.assertRaisesRegex(SystemExit, "no free port"):
                fedlab.free_port()


def choose_in_lab(pipe, candidate):
    with pipe:
        if candidate is not None:
            fedlab.LAB_PORTS = range(candidate, candidate + 1)
        try:
            pipe.send(fedlab.free_port())
        except SystemExit as exc:
            pipe.send(str(exc))
        pipe.poll(30)  # Keep the lab alive until the parent closes its end.


@unittest.skipUnless(sys.platform == "linux", "Linux lab port reservations")
class ParallelLabs(unittest.TestCase):
    @contextmanager
    def lab(self, candidate=None):
        ctx = multiprocessing.get_context("spawn")
        parent, child = ctx.Pipe()
        with parent, child:
            proc = ctx.Process(target=choose_in_lab, args=(child, candidate))
            proc.start()
            child.close()
            try:
                self.assertTrue(parent.poll(10), "lab did not report a port")
                yield parent.recv()
            finally:
                parent.close()
                proc.join(5)
                if proc.is_alive():
                    proc.kill()
                    proc.join(5)
                self.assertEqual(proc.exitcode, 0)

    def test_port_stays_reserved_between_server_starts(self):
        with self.lab() as port:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", port))
            with self.lab(port) as other:
                self.assertRegex(str(other), "no free port")
        with self.lab(port) as reused:
            self.assertEqual(reused, port)


if __name__ == "__main__":
    unittest.main()
