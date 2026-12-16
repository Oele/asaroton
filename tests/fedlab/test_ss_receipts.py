"""Exercise the sliding sync receipt lab without a server or a real long poll."""
import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ssreceiptstest as lab


ADA, BEN = "@ada:test", "@ben:test"
ROOM, OTHER = "!room:test", "!other:test"


class SlidingSyncReceipts(unittest.TestCase):
    def exercise(self, *, key=ROOM, room=ROOM, event_type="m.receipt", event_id="$two",
                 reader=BEN, kinds=("m.read",), hide_private=False, out_of_scope=None):
        written = {}
        timeline = []
        owner_views = []

        def request(method, path, body, token):
            if path.endswith(("/createRoom", "/join")):
                return 200, {"room_id": ROOM}
            if "/send/" in path:
                timeline.append("$" + body["body"])
                return 200, {"event_id": timeline[-1]}
            if "/receipt/" in path:
                _, kind, target = path.rsplit("/", 2)
                written[kind] = unquote(target)
                return 200, {}

            if not path.startswith(lab.SLIDING):
                raise RuntimeError(path)
            limit = body["lists"]["all_rooms"]["timeline_limit"]
            if token == "a":
                self.assertEqual(limit, 1)
            content = {}
            for kind, target in written.items():
                if "&pos=" not in path and target not in timeline[-limit:]:
                    continue
                if kind == "m.read" or (token == "b" and not hide_private):
                    content.setdefault(target, {})[kind] = {BEN: {"ts": 1}}
            rooms = {ROOM: {"type": "m.receipt", "room_id": ROOM, "content": content}}
            if token == "b":
                owner_views.append(written.copy())
            elif body["extensions"]["receipts"].get("rooms") == []:
                phase = "incremental" if "&pos=" in path else "initial"
                if out_of_scope and phase == out_of_scope[0]:
                    content[written["m.read"]] = {"m.read": {out_of_scope[1]: {"ts": 1}}}
                else:
                    rooms = {}
            elif written.get("m.read") == "$two":
                marks = {kind: {reader: {"ts": 1}} for kind in kinds}
                # Ada can see her own private receipt on this same event.
                marks.setdefault("m.read.private", {})[ADA] = {"ts": 2}
                rooms = {key: {"type": event_type, "room_id": room, "content": {event_id: marks}}}
            return 200, {"pos": "p", "extensions": {"receipts": {"rooms": rooms}}}

        hs = Mock()
        hs.register.side_effect = {"ada": (ADA, "a"), "ben": (BEN, "b")}.__getitem__
        hs.req.side_effect = request
        with (patch.object(lab.http.client, "HTTPConnection"), patch.object(lab.time, "sleep"),
              patch.object(lab, "check", self.assertTrue), redirect_stdout(io.StringIO())):
            lab.run(hs, {})
        return owner_views

    def test_owner_sees_both_receipts(self):
        self.assertIn({"m.read": "$two", "m.read.private": "$two"}, self.exercise())

    def test_missing_private_control(self):
        with self.assertRaises(AssertionError):
            self.exercise(hide_private=True)

    def test_receipt_must_match_room_and_event(self):
        for change in (dict(key=OTHER), dict(room=OTHER), dict(key=OTHER, room=OTHER),
                       dict(event_type="m.typing"), dict(reader=ADA),
                       dict(event_id="$stale"), dict(event_id="two")):
            with self.subTest(**change), self.assertRaises(AssertionError):
                self.exercise(**change)

    def test_private_receipt_cannot_replace_or_accompany_public_receipt(self):
        for kinds in (("m.read.private",), ("m.read", "m.read.private")):
            with self.subTest(kinds=kinds), self.assertRaises(AssertionError):
                self.exercise(kinds=kinds)

    def test_receipt_outside_requested_scope(self):
        for phase in ("initial", "incremental"):
            for user in (BEN, ADA):
                with self.subTest(phase=phase, user=user), self.assertRaises(AssertionError):
                    self.exercise(out_of_scope=(phase, user))


if __name__ == "__main__":
    unittest.main()
