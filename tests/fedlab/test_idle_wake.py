"""Exercise idle sync and its device changes without waiting or making requests."""
import io
import sys
import threading
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import idlewaketest as lab
    import fedlab


class IdleWake(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.clock = self.enterContext(patch.object(lab, "time"))
        self.hs = Mock()
        self.hs.register.side_effect = lambda name: (f"@{name}:test", name)
        self.hs.req.side_effect = self.request
        self.error_at = None
        self.logouts = Counter()
        # Each mode starts with a snapshot, followed by Ben and then Cara.
        self.changes = iter([[], [], ["@cara:test"]] * 2)

    def request(self, method, path, body=None, token=None):
        if path.endswith("/login"):
            token = body["identifier"]["user"]
            if self.error_at == "login" and token == "ben":
                return 500, {"error": "failed login"}
            return 200, {"access_token": token}
        if path.endswith("/logout"):
            if self.error_at == "logout" and token == "ben":
                return 500, {"error": "failed logout"}
            self.logouts[token] += 1
            return 200, {}
        if "/sync?" in path:
            lists = {"changed": next(self.changes)}
            return 200, {"next_batch": "b", "pos": "p", "device_lists": lists,
                         "extensions": {"e2ee": {"device_lists": lists}}}
        return 200, {"room_id": "!r:test"}

    def scenario(self, classic=(1, 11), sliding=(41, 51), first_wake=20.5):
        # Give each thread its own clock so scheduling cannot change the result.
        # Cara's logout responses arrive several seconds after both syncs wake.
        caller = threading.current_thread()
        sync = iter([0, 12, 20, 21, 40, 52, 60, 61])
        churn = iter([*classic, first_wake, 28, *sliding, 60.5, 68])
        self.clock.monotonic.side_effect = lambda: next(sync if threading.current_thread() is caller else churn)
        lab.run(self.hs, {})

    def test_worker_login_error(self):
        self.error_at = "login"
        with self.assertRaisesRegex(AssertionError, "failed login"):
            self.scenario()

    def test_worker_logout_error(self):
        self.error_at = "logout"
        with self.assertRaisesRegex(AssertionError, "failed logout"):
            self.scenario()

    def test_device_changes_during_wait(self):
        self.scenario()
        self.assertEqual(self.logouts, {"ben": 50, "cara": 2})
        self.assertEqual(fedlab.failures, [])

    def test_classic_changes_finish_too_late(self):
        self.scenario(classic=(1, 13))
        self.assertEqual(len(fedlab.failures), 1)

    def test_sliding_changes_finish_too_late(self):
        self.scenario(sliding=(41, 53))
        self.assertEqual(len(fedlab.failures), 1)

    def test_changes_began_before_sync(self):
        self.scenario(sliding=(39, 51))
        self.assertEqual(len(fedlab.failures), 1)

    def test_wake_preceded_room_mate_change(self):
        self.scenario(first_wake=22)
        self.assertEqual(len(fedlab.failures), 1)


if __name__ == "__main__":
    unittest.main()
