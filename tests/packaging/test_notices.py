"""Run the release notice collector on small Git and crates.io package layouts."""
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class ReleaseNotices(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.script = self.root / "scripts/copy-dependency-notices.py"
        self.supplements = self.script.parent / "license-sources"
        self.supplements.mkdir(parents=True)
        shutil.copyfile(Path(__file__).resolve().parents[2] / "scripts" / self.script.name, self.script)
        (self.supplements / "revisions.json").write_text('{"reviewed": "upstream"}')
        self.out = self.root / "output"
        self.crate = self.root / "sources/crates/example"
        self.crate.mkdir(parents=True)
        (self.crate / "vendor").mkdir()
        (self.crate / "vendor/LICENSE").write_text("vendored attribution")

    def collect(self, package_id):
        def artifact(manifest, package):
            return json.dumps({"reason": "compiler-artifact", "manifest_path": str(manifest),
                               "package_id": package})
        records = [artifact(self.root / "crates/asaroton/Cargo.toml", "path+file:///src#asaroton@0.1.0"),
                   artifact(self.crate / "Cargo.toml", package_id)]
        return subprocess.run([sys.executable, "-I", self.script, self.out],
                              input="\n".join(records), capture_output=True, text=True)

    def test_git_workspace_and_vendored_notices(self):
        workspace = self.root / "sources"
        (workspace / ".git").mkdir()
        (workspace / "Cargo.toml").write_text('[workspace.package]\nlicense = "Apache-2.0"\n')
        (workspace / "LICENSE").write_text("workspace licence")
        (workspace / "NOTICE").write_text("workspace credit")
        (self.crate / "Cargo.toml").write_text('[package]\nname = "example"\nlicense.workspace = true\n')
        result = self.collect("git+https://example.org/repo?rev=abcd#example@1.2.3")
        self.assertEqual(result.returncode, 0, result.stderr)
        package = self.out / "dependencies/example-1.2.3"
        self.assertEqual((package / "NOTICE").read_text(), "workspace credit")
        self.assertEqual((package / "LICENSE").read_text(), "workspace licence")
        self.assertEqual((package / "crates/example/vendor/LICENSE").read_text(), "vendored attribution")
        self.assertEqual(json.loads((self.out / "dependencies.json").read_text())[0]["license"], "Apache-2.0")

    def test_supplement_only_for_reviewed_revision(self):
        (self.crate / "Cargo.toml").write_text('[package]\nname = "example"\nlicense = "MIT"\n')
        (self.supplements / "upstream").mkdir()
        (self.supplements / "upstream/LICENSE").write_text("package licence")
        vcs = self.crate / ".cargo_vcs_info.json"
        vcs.write_text('{"git":{"sha1":"new-revision"}}')
        package_id = "registry+https://example.org/index#example@1.2.3"
        rejected = self.collect(package_id)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("No reviewed licence text", rejected.stderr)
        self.out = self.root / "reviewed-output"
        vcs.write_text('{"git":{"sha1":"reviewed"}}')
        accepted = self.collect(package_id)
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        package = self.out / "dependencies/example-1.2.3"
        self.assertEqual((package / "LICENSE").read_text(), "package licence")
        self.assertEqual((package / "vendor/LICENSE").read_text(), "vendored attribution")


if __name__ == "__main__":
    unittest.main()
