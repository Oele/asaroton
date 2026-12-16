"""Check key claims against the actual upload without a server."""
import io
import sys
import threading
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from itertools import count
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import keyuploadtest as lab


class KeyUpload(unittest.TestCase):
    def setUp(self):
        self.uploaded = threading.Event()
        self.claim = Mock()
        self.enterContext(redirect_stdout(io.StringIO()))
        clock = Mock(wraps=lab.time)
        clock.sleep.return_value = None
        self.enterContext(patch.object(lab, "time", clock))
        self.enterContext(patch.object(lab, "secrets")).token_hex.return_value = "abc123"
        self.enterContext(patch.object(lab, "b64", side_effect=(f"key{i}" for i in count())))
        self.enterContext(patch.object(lab, "register", side_effect=lambda name: (name, name, "password")))
        self.enterContext(patch.object(lab, "call", self.request))

    def request(self, method, path, body=None, token=None):
        if "/sync?" in path:
            if "timeout=5000" in path:
                self.assertTrue(self.uploaded.wait(3))
                return {"next_batch": "b", "device_lists": {"changed": ["dave"]}}
            return {"next_batch": "a"}
        if path.endswith("/keys/upload"):
            self.upload = deepcopy(body)
            self.uploaded.set()
            return {"one_time_key_counts": {"signed_curve25519": 50}}
        if path.endswith("/keys/query"):
            return {"device_keys": {"dave": {"device": self.upload["device_keys"]}}}
        if path.endswith("/keys/claim"):
            self.assertEqual(body, {"one_time_keys": {"dave": {"device": "signed_curve25519"}}})
            keys = self.claim(list(self.upload["one_time_keys"].items()))
            return {"one_time_keys": {"dave": {"device": keys}}}
        return {"room_id": "!room", "device_id": "device", "access_token": "new"}

    def outcome(self, respond):
        self.claim.side_effect = respond
        with self.assertRaises(SystemExit) as raised:
            lab.main(1)
        self.claim.assert_called_once()
        self.assertIsNotNone(raised.exception.code)
        return raised.exception.code

    def test_zero_rounds_rejected_before_registration(self):
        with self.assertRaises(SystemExit) as raised:
            lab.main(0)
        self.assertTrue(raised.exception.code)
        lab.register.assert_not_called()

    def test_one_uploaded_key(self):
        self.assertEqual(self.outcome(lambda keys: dict(keys[-1:])), 0)

    def test_fallback_key(self):
        self.assertNotEqual(self.outcome(lambda keys: self.upload["fallback_keys"]), 0)

    def test_unknown_id(self):
        self.assertNotEqual(self.outcome(lambda keys: {"signed_curve25519:unknown": keys[0][1]}), 0)

    def test_changed_value(self):
        self.assertNotEqual(self.outcome(lambda keys: {keys[0][0]: {**keys[0][1], "key": "changed"}}), 0)

    def test_changed_signatures(self):
        self.assertNotEqual(self.outcome(lambda keys: {keys[0][0]: {**keys[0][1], "signatures": {}}}), 0)

    def test_two_keys(self):
        self.assertNotEqual(self.outcome(lambda keys: dict(keys[:2])), 0)

    def test_empty_claim(self):
        self.assertNotEqual(self.outcome(lambda keys: {}), 0)

    def test_claim_error_reaches_caller(self):
        self.assertEqual(self.outcome(SystemExit("claim failed")), "claim failed")

    def test_connection_error_reaches_caller(self):
        error = ConnectionResetError("claim failed")
        self.claim.side_effect = error
        with self.assertRaises(ConnectionResetError) as raised:
            lab.main(1)
        self.assertIs(raised.exception, error)


if __name__ == "__main__":
    unittest.main()
