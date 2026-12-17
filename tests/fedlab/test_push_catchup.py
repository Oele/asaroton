"""Check the evidence for catch-up and delivery in the push burst lab."""
import sys
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import pushcatchuptest as lab


def line(fields):
    return f"INFO the push worker fell behind: catching up from the database lost=13 {fields}\n"


class CatchUpPositions(unittest.TestCase):
    def test_only_burst_positions_after_from_through_upto(self):
        lines = [line("from=12 upto=24")]
        self.assertEqual(lab.catchup_positions(lines, {12, 13, 18, 24, 25}), {13, 18, 24})
        self.assertEqual(lab.catchup_positions(lines, set()), set())

    def test_overlapping_and_disjoint_ranges(self):
        lines = [line("from=0 upto=5"), line("from=3 upto=7"), line("from=10 upto=12")]
        self.assertEqual(lab.catchup_positions(lines, {1, 4, 7, 9, 10, 11}), {1, 4, 7, 11})

    def test_setup_and_empty_ranges_do_not_establish_catch_up(self):
        positions = {12, 14}
        self.assertEqual(lab.catchup_positions([], positions), set())
        for fields in ("from=1 upto=11", "from=12 upto=12", "from=15 upto=11", "from=12 upto=13"):
            with self.subTest(fields=fields):
                self.assertEqual(lab.catchup_positions([line(fields)], positions), set())

    def test_missing_or_malformed_positions(self):
        for fields in ("from=1", "upto=14", "from=? upto=14", "from=1 upto=14x"):
            with self.subTest(fields=fields):
                self.assertEqual(lab.catchup_positions([line(fields)], {12, 14}), set())


class Deliveries(unittest.TestCase):
    def accepted(self, events):
        results = []
        with patch.object(lab, "check", side_effect=lambda ok, message: results.append(ok)):
            lab.check_deliveries(["$a", "$b"], ["$c", "$d"], "$probe", Counter(events))
        self.assertTrue(results)
        return all(results)

    def test_probe_can_arrive_before_the_last_burst_message(self):
        self.assertTrue(self.accepted(["$b", "$probe", "$a"]))

    def test_missing_or_duplicate_burst_message(self):
        self.assertFalse(self.accepted(["$a", "$probe"]))
        self.assertFalse(self.accepted(["$a", "$b", "$b", "$probe"]))
        self.assertFalse(self.accepted(["$a", "$a", "$probe"]))

    def test_message_from_a_room_without_bob(self):
        self.assertFalse(self.accepted(["$a", "$b", "$probe", "$d"]))

    def test_missing_or_duplicate_probe(self):
        self.assertFalse(self.accepted(["$a", "$b"]))
        self.assertFalse(self.accepted(["$a", "$b", "$probe", "$probe"]))


if __name__ == "__main__":
    unittest.main()
