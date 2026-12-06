"""Deploy two source revisions to a local receiver using real, offline Cargo builds."""
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


DEPLOY_SCRIPT = Path(__file__).resolve().parents[2] / "scripts/deploy.sh"


class DeployReleaseIsolation(unittest.TestCase):
    def test_release_belongs_to_selected_checkout(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            origin = root / "origin"
            origin.mkdir()
            tools = root / "bin"
            tools.mkdir()
            received = root / "received"
            # Only the local helper runs. Keep the checksum and stdin from the real invocation.
            sudo = tools / "sudo"
            sudo.write_text(
                '#!/bin/sh\nset -eu\n'
                'if [ "$1 $2 $3" = "-n /usr/local/sbin/asaroton-deploy backup-protocol" ]; then echo 1; exit 0; fi\n'
                '[ "$1 $2 $3" = "-n /usr/local/sbin/asaroton-deploy deploy" ]\n'
                '[ "$5" = backup-v1 ]\n'
                'cat > "$RECEIVED"\nchmod +x "$RECEIVED"\n'
                'printf "%s  %s\\n" "$4" "$RECEIVED" | sha256sum --check --status\n'
            )
            sudo.chmod(0o700)
            shared_target = root / "shared target"
            shared_build = root / "shared build"
            for path in (shared_target, shared_build):
                path.mkdir()
                (path / "existing").write_text("another build")
            env = {
                "HOME": str(root),
                "PATH": f"{tools}:{os.environ['PATH']}",
                "RUSTUP_HOME": os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup")),
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_ALLOW_PROTOCOL": "file",
                "CARGO_HOME": str(root / "cargo"),
                "CARGO_NET_OFFLINE": "true",
                "CARGO_TARGET_DIR": str(shared_target),
                "CARGO_BUILD_BUILD_DIR": str(shared_build),
                "XDG_CACHE_HOME": str(root / "cache"),
                "RECEIVED": str(received),
            }
            if "RUSTUP_TOOLCHAIN" in os.environ:
                env["RUSTUP_TOOLCHAIN"] = os.environ["RUSTUP_TOOLCHAIN"]

            def run(args, cwd=origin, succeeds=True):
                result = subprocess.run(args, cwd=cwd, env=env, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, timeout=60)
                self.assertEqual(result.returncode == 0, succeeds, result.stdout)
                return result.stdout.strip()

            def assert_shared_caches_untouched():
                for path in (shared_target, shared_build):
                    self.assertEqual(list(path.iterdir()), [path / "existing"])
                    self.assertEqual((path / "existing").read_text(), "another build")

            rustc = run(["rustc", "-vV"]).splitlines()
            env["CARGO_BUILD_TARGET"] = next(line.removeprefix("host: ") for line in rustc
                                            if line.startswith("host: "))
            run(["git", "init", "-q", "-b", "main"])
            run(["git", "config", "user.name", "Fixture"])
            run(["git", "config", "user.email", "fixture@example.org"])
            scripts = origin / "scripts"
            scripts.mkdir()
            shutil.copy(DEPLOY_SCRIPT, scripts / "deploy.sh")
            check = scripts / "check.sh"
            check.write_text('#!/bin/sh\nset -eu\ncargo check --locked --offline\n'
                             'if [ -n "${CHECK_EDIT:-}" ]; then\n'
                             '  printf "%s\\n" "$CHECK_EDIT" > src/main.rs\nfi\n')
            check.chmod(0o700)
            (origin / "src").mkdir()
            (origin / "Cargo.toml").write_text(
                '[package]\nname = "asaroton"\nversion = "0.1.0"\nedition = "2021"\n'
            )
            (origin / "src/main.rs").write_text('fn main() { println!("first"); }\n')
            run(["cargo", "generate-lockfile", "--offline"])
            run(["git", "add", "."])
            run(["git", "commit", "-qm", "first"])

            # Both checkouts exist before either build. Advance the fixture origin to the
            # second revision only after the first deployment, as on successive releases.
            first, later = root / "first", root / "later"
            for checkout in (first, later):
                run(["git", "clone", "-q", str(origin), str(checkout)])
            (later / "src/main.rs").write_text('fn main() { println!("later"); }\n')
            run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.org",
                 "commit", "-qam", "later"], cwd=later)

            run([first / "scripts/deploy.sh", "local"], cwd=first)
            self.assertEqual(run([received], cwd=first), "first")
            run(["git", "pull", "-q", "--ff-only", str(later), "main"])
            run([later / "scripts/deploy.sh", "local"], cwd=later)
            self.assertEqual(run([received], cwd=later), "later")
            assert_shared_caches_untouched()

            received.unlink()
            env["CHECK_EDIT"] = 'fn main() { println!("changed during validation"); }'
            run([later / "scripts/deploy.sh", "local"], cwd=later, succeeds=False)
            self.assertEqual((later / "src/main.rs").read_text().strip(), env["CHECK_EDIT"])
            self.assertFalse(received.exists())
            assert_shared_caches_untouched()

            assert_shared_caches_untouched()


if __name__ == "__main__":
    unittest.main()
