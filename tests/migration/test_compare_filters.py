"""Exercise saved-filter verification through the CLI with fixed psql CSV streams."""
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


class CompareFilters(unittest.TestCase):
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
    *"FROM user_filters"*|*"FROM filters"*)
        [ "${batch:-0}" -gt 0 ] || { echo 'missing psql fetch batch' >&2; exit 2; } ;;
esac
case "$sql" in
    *quote_literal*) printf "%s\n" "'{}'" ;;
    *"FROM user_filters"*) cat "$FIXTURE/source"; exit "$SOURCE_STATUS" ;;
    *"FROM filters"*) cat "$FIXTURE/destination"; exit "$DEST_STATUS" ;;
esac
""")
        psql.chmod(0o700)

    def compare(self, source, destination, source_status=0, dest_status=0):
        for name, rows in (("source", source), ("destination", destination)):
            with (self.root / name).open("w", newline="", encoding="utf-8") as handle:
                csv.writer(handle).writerows(rows)
        result = subprocess.run(
            [sys.executable, "-I", SCRIPT, "source", "destination"], capture_output=True,
            text=True, timeout=10,
            env={"PATH": f"{self.root}:{os.defpath}", "FIXTURE": str(self.root),
                 "SOURCE_STATUS": str(source_status), "DEST_STATUS": str(dest_status)},
        )
        self.assertNotIn("private-filter-value", result.stdout + result.stderr)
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


if __name__ == "__main__":
    unittest.main()
