"""Exercise the migration verifier through its CLI with fixed psql CSV streams."""
import csv
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/compare-synapse.py"
ALICE = "@alice:example.org"
BOB = "@bob:example.org"


class CompareSynapse(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        psql = self.root / "psql"
        psql.write_text("""#!/bin/sh
sql=$(cat)
batch=
for arg do
    case "$arg" in FETCH_COUNT=*) batch=${arg#FETCH_COUNT=} ;; esac
done
case "$sql" in
    *quote_literal*) printf "%s\n" "'{}'"; exit 0 ;;
    *"FROM user_filters"*) kind=filters; side=source ;;
    *"FROM filters"*) kind=filters; side=destination ;;
    *"JOIN profiles"*) kind=profiles; side=source ;;
    *jsonb_build_array*profile_fields*) kind=profiles; side=destination ;;
    *state_group_edges*) kind=groups; side=source ;;
    *prev_group*"FROM state_groups"*) kind=groups; side=destination ;;
    *"membership IS NULL"*)
        kind=state
        case " $* " in *" -d source "*) side=source ;; *) side=destination ;; esac ;;
    *) exit 0 ;;
esac
[ "${batch:-0}" -gt 0 ] || { echo 'missing psql fetch batch' >&2; exit 2; }
[ "$kind" = "$COMPARISON" ] || exit 0
cat "$FIXTURE/$side"
if [ "$side" = source ]; then exit "$SOURCE_STATUS"; else exit "$DEST_STATUS"; fi
""")
        psql.chmod(0o700)

    def compare(self, source, destination, source_status=0, dest_status=0, *, comparison="filters"):
        for name, rows in (("source", source), ("destination", destination)):
            with (self.root / name).open("w", newline="", encoding="utf-8") as handle:
                csv.writer(handle).writerows(rows)
        result = subprocess.run(
            [sys.executable, "-I", SCRIPT, "source", "destination"], capture_output=True,
            text=True, timeout=10,
            env={"PATH": f"{self.root}:{os.defpath}", "FIXTURE": str(self.root), "COMPARISON": comparison,
                 "SOURCE_STATUS": str(source_status), "DEST_STATUS": str(dest_status)},
        )
        self.assertNotIn("private-filter-value", result.stdout + result.stderr)
        self.assertNotIn("private-profile", result.stdout + result.stderr)
        return result

    def test_equal_and_empty(self):
        source = [(ALICE, 2, '{\n"n": 123.000000000000000000001, "types": ["private-filter-value"]}')]
        destination = [(ALICE, 2, '{"types":["private-filter-value"],"n":123000000000000000000001e-21}')]
        for a, b in ((source, destination), ([], [])):
            with self.subTest(count=len(a)):
                result = self.compare(a, b)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"saved filters for active users: {len(a)} synapse, {len(b)} asaroton, 0 differences",
                              result.stdout.splitlines())
                self.assertEqual(result.stdout.splitlines()[-1], "OK")

    def test_the_import_leaves_out_a_nul(self):
        source = [(ALICE, 2, r'{"types": ["a\u0000b\u0000", "\\u0000", "\\\u0000"]}')]
        for types, differences in (r'["ab", "\\u0000", "\\"]', 0), (r'["ab", "", "\\"]', 1):
            result = self.compare(source, [(ALICE, 2, '{"types": ' + types + "}")])
            self.assertIn(f"saved filters for active users: 1 synapse, 1 asaroton, {differences} differences", result.stdout.splitlines())

    def test_missing_extra_and_changed(self):
        source = [(ALICE, 2, '{}'), (ALICE, 10, '{}'), (BOB, 2, '{"private-filter-value":true}')]
        destination = [(ALICE, 10, '{}'), (BOB, 2, '{"private-filter-value":1}'), (BOB, 10, '{}')]
        result = self.compare(source, destination)
        self.assertEqual(result.returncode, 1, result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("saved filters for active users: 3 synapse, 3 asaroton, 3 differences", lines)
        self.assertIn(f"   {ALICE} filter 2: missing in asaroton", lines)
        self.assertIn(f"   {BOB} filter 2: filter definition differs", lines)
        self.assertIn(f"   {BOB} filter 10: only in asaroton", lines)
        self.assertEqual(lines[-1], "3 differences")

    def test_only_one_side_has_rows(self):
        rows = [(ALICE, i, '{"field":"private-filter-value"}') for i in range(18)]
        for a, b in (([], rows), (rows, [])):
            with self.subTest(source=len(a)):
                result = self.compare(a, b)
                self.assertEqual(result.returncode, 1, result.stderr)
                lines = result.stdout.splitlines()
                self.assertIn(f"saved filters for active users: {len(a)} synapse, {len(b)} asaroton, 18 differences",
                              lines)
                details = [line for line in lines if line.startswith("   ")]
                direction = "missing in asaroton" if a else "only in asaroton"
                first_labels = sorted(f"{ALICE} filter {i}" for i in range(18))[:15]
                self.assertEqual(details, [f"   {label}: {direction}" for label in first_labels])
                self.assertEqual(lines[-1], "18 differences")

    def test_psql_error_before_or_after_rows(self):
        for rows in ([], [(ALICE, 2, '{}')]):
            for source, dest in ((3, 0), (0, 3)):
                with self.subTest(rows=len(rows), source=source, dest=dest):
                    result = self.compare(rows, rows, source, dest)
                    self.assertEqual(result.returncode, 3, result.stderr)
                    self.assertNotIn("OK", result.stdout.splitlines())

    def test_invalid_definition_reports_only_its_key(self):
        source = [(ALICE, 2, '{}'), (ALICE, 10, '{"private-filter-value":')]
        result = self.compare(source, [(ALICE, 2, '{}'), (ALICE, 10, '{}')])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"{ALICE} filter 10", result.stderr)
        self.assertNotIn("OK", result.stdout.splitlines())

    def test_equivalent_profiles(self):
        source = [(ALICE, '["private-profile-name",null, {"tag":[true,null], "n":123.000000000000000000001}]')]
        destination = [(ALICE, '["private-profile-name", null, {"n":123000000000000000000001e-21,"tag":[true,null]}]')]
        result = self.compare(source, destination, comparison="profiles")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("profiles per account: 1 synapse, 1 asaroton, 0 differences", result.stdout.splitlines())
        self.assertEqual(result.stdout.splitlines()[-1], "OK")

    def test_changed_and_one_sided_profiles(self):
        decimal = '[null, "mxc://example.org/private-profile-avatar", {"n":1.0000000000000000001}]'
        source = [(ALICE, decimal), (BOB, '[null,null,{"private-profile-key":true}]'),
                  ("@cara:test", '[null,null,{}]'), ("@left:test", '[null,null,{}]')]
        destination = [(ALICE, decimal.replace("0001}", "0002}")),
                       (BOB, '[null,null,{"private-profile-key":1}]'),
                       ("@cara:test", '["",null,{}]'), ("@right:test", '[null,null,{}]')]
        result = self.compare(source, destination, comparison="profiles")
        self.assertEqual(result.returncode, 1, result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("profiles per account: 4 synapse, 4 asaroton, 5 differences", lines)
        for user in (ALICE, BOB, "@cara:test"):
            self.assertIn(f"   {user}: profile differs", lines)
        self.assertIn("   @left:test: missing in asaroton", lines)
        self.assertIn("   @right:test: only in asaroton", lines)
        self.assertEqual(lines[-1], "5 differences")

    def test_state_group_rooms_and_parents(self):
        red, blue = "!red:example.org", "!blue:example.org"
        source = [(0, red, None), (2, red, 0), (10, red, None), (11, blue, None)]
        result = self.compare(source, source, comparison="groups")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("state group identities and parents: 4 synapse, 4 asaroton, 0 differences",
                      result.stdout.splitlines())

        # Both rooms retain their original counts. Group 2 loses its parent; 10 and 11 swap rooms.
        destination = [(0, red, None), (2, red, None), (10, blue, None), (11, red, None)]
        result = self.compare(source, destination, comparison="groups")
        self.assertEqual(result.returncode, 1, result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("state group identities and parents: 4 synapse, 4 asaroton, 3 differences", lines)
        for group in (2, 10, 11):
            self.assertIn(f"   state group {group}: room or parent differs", lines)
        self.assertEqual(lines[-1], "3 differences")

    def test_replaced_state_group_id(self):
        room = "!red:example.org"
        source = [(1, room, None), (2, room, 1), (10, room, 1)]
        destination = [(1, room, None), (10, room, 1), (12, room, 1)]
        result = self.compare(source, destination, comparison="groups")
        self.assertEqual(result.returncode, 1, result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("state group identities and parents: 3 synapse, 3 asaroton, 2 differences", lines)
        self.assertIn("   state group 2: missing in asaroton", lines)
        self.assertIn("   state group 12: only in asaroton", lines)
        self.assertEqual(lines[-1], "2 differences")

    def test_current_state_reports_differences_by_room(self):
        room = "!blue:example.org"
        def member(key, event, membership):
            return (room, "m.room.member", "@private-state-" + key, "$private-state-" + event,
                    "t" if membership is None else "f", membership)

        stable = ("!red:example.org", "m.room.name", "", "$private-state-name", "t", None)
        source = [member("a", "1", "join"), member("b", "2", "join"), member("c", "3", None),
                  member("d", "4", "invite"), (room, "org.example.old", "", "$same", "t", None), stable]
        result = self.compare(source, source, comparison="state")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("current state rows per room: 2 synapse, 2 asaroton, 0 differences",
                      result.stdout.splitlines())

        # Equal totals. Swap two event IDs, change two memberships and replace one type.
        destination = [member("a", "2", "join"), member("b", "1", "join"), member("c", "3", ""),
                       member("d", "4", "leave"), (room, "org.example.new", "", "$same", "t", None), stable]
        result = self.compare(source, destination, comparison="state")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("private-state-", result.stdout + result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("current state rows per room: 2 synapse, 2 asaroton, 1 differences", lines)
        self.assertIn(f"   {room}: 1 missing, 1 extra, 4 changed", lines)
        self.assertEqual(lines[-1], "1 differences")

    def test_current_state_rooms_only_on_one_side(self):
        rooms = [f"!room{i:02}:example.org" for i in range(17)]
        rows = [(room, "m.room.name", "", "$private-state-name", "t", None) for room in rooms]
        result = self.compare(rows[::2], rows[1::2], comparison="state")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("private-state-", result.stdout + result.stderr)
        lines = result.stdout.splitlines()
        self.assertIn("current state rows per room: 9 synapse, 8 asaroton, 17 differences", lines)
        details = [line for line in lines if line.startswith("   ")]
        self.assertEqual(len(details), 15)
        self.assertIn(f"   {rooms[0]}: 1 missing, 0 extra, 0 changed", details)
        self.assertIn(f"   {rooms[1]}: 0 missing, 1 extra, 0 changed", details)
        self.assertEqual(lines[-1], "17 differences")


if __name__ == "__main__":
    unittest.main()
