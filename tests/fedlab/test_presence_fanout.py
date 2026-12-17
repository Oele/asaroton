"""Check the federation presence lab without sleeps or network requests."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedpresencetest as lab


PEER = "127.0.0.1:8008"


def sent(types, destination=PEER):
    return f"DEBUG transaction sent destination={destination} edu_types={types} txn_id=test"


class PresenceFanout(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(lab.time, "sleep"))
        self.enterContext(patch.object(lab, "check", self.assertTrue))
        self.hs1, self.hs2 = Mock(), Mock()
        self.hs1.name, self.hs2.name = "local.test", PEER

    def test_counts_each_presence_in_mixed_batches(self):
        self.hs1.log_lines.return_value = [sent("m.presence,m.typing,m.presence"),
                                          sent("m.receipt,m.presence")]
        self.assertEqual(lab.presence_edus(self.hs1, self.hs2), 3)

    def test_only_exact_destination_and_edu_type_count(self):
        self.hs1.log_lines.return_value = [sent("m.presence", PEER + "0"),
                                          sent("m.presence.extra,org.example.m.presence"),
                                          sent("m.typing") + " detail=m.presence"]
        self.assertEqual(lab.presence_edus(self.hs1, self.hs2), 0)

    def exercise(self, *, bad_sync=None, response=None, local=200, remote=200, types="m.presence"):
        syncs = []

        def request(method, path, body=None, token=None):
            url = urlsplit(path)
            if url.path.endswith("/login"):
                return 200, {"access_token": "web"}
            if url.path.endswith("/createRoom"):
                return 200, {"room_id": "!room:local.test"}
            if url.path.endswith("/sync"):
                state, = parse_qs(url.query)["set_presence"]
                syncs.append((method, token, state))
                if token == bad_sync and len(syncs) > 58:
                    return response
                return 200, {"next_batch": str(len(syncs))}
            if url.path.endswith("/status"):
                return local, {"presence": "online"}
            raise ValueError(path)

        self.hs1.register.return_value = ("@alice:local.test", "phone")
        self.hs2.register.return_value = ("@bob:" + PEER, "bob")
        self.hs1.req.side_effect = request
        self.hs2.req.side_effect = [(200, {}), (remote, {"presence": "online"})]
        self.hs1.log_lines.side_effect = [[], [sent(types)]]
        lab.run(self.hs1, self.hs2)
        return syncs

    def test_thirty_pairs_of_disagreeing_devices(self):
        expected = [("GET", "phone", "online"), ("GET", "web", "unavailable")]
        self.assertEqual(self.exercise(), expected * 30)

    def test_even_the_last_sync_must_succeed_on_both_devices(self):
        invalid = [(500, {"next_batch": "valid"}), (200, {}), (200, {"next_batch": ""}),
                   (200, {"next_batch": 1})]
        for token in ("phone", "web"):
            for response in invalid:
                with self.subTest(token=token, response=response), self.assertRaises(AssertionError):
                    self.exercise(bad_sync=token, response=response)

    def test_online_body_cannot_hide_a_status_error(self):
        for host in ("local", "remote"):
            with self.subTest(host=host), self.assertRaises(AssertionError):
                self.exercise(**{host: 500})

    def test_one_transaction_can_exceed_the_limit(self):
        with self.assertRaises(AssertionError):
            self.exercise(types=",".join(["m.presence"] * 4))


if __name__ == "__main__":
    unittest.main()
