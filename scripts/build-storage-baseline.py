#!/usr/bin/env python3
"""Build the previous homeserver for the CI backup and upgrade checks."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib


ROOT = Path(__file__).resolve().parents[1]


def build(revision, destination):
    # GitHub reports an all-zero previous SHA on the first push to a branch.
    if not revision or revision == "0" * 40:
        revision = "HEAD^1"
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{revision}^{{commit}}"],
        cwd=ROOT, text=True,
    ).strip()
    if destination.exists():
        raise FileExistsError(destination)
    with tempfile.TemporaryDirectory(prefix="storage-baseline-", dir=destination.parent) as tmp:
        work = Path(tmp)
        source = work / "source"
        subprocess.run(["git", "clone", "--quiet", "--shared", "--no-checkout", str(ROOT), source],
                       check=True)
        subprocess.run(["git", "checkout", "--quiet", "--detach", commit], cwd=source, check=True)

        with (source / "crates/asaroton/Cargo.toml").open("rb") as stream:
            features = tomllib.load(stream).get("features", {})
        pilots = [engine for engine in ("sqlite", "mysql") if f"{engine}-pilot" in features]
        enabled = ["--features", ",".join(f"{engine}-pilot" for engine in pilots)] if pilots else []
        print(f"Building {commit} for {', '.join(['postgres', *pilots])}", flush=True)
        environment = os.environ.copy()
        environment.pop("CARGO_BUILD_BUILD_DIR", None)
        target = work / "target"
        subprocess.run(["cargo", "build", "--locked", "-p", "asaroton", "--target-dir", target,
                        *enabled], cwd=source, env=environment, check=True)

        result = work / "result"
        result.mkdir(mode=0o700)
        shutil.copy2(target / "debug/asaroton", result / "asaroton")
        with (result / "schemas").open("x") as schemas:
            for engine in ("postgres", *pilots):
                name = "migrations" if engine == "postgres" else f"migrations-{engine}"
                directory = source / "crates/asaroton-store" / name
                versions = sorted(int(path.name.split("_", 1)[0]) for path in directory.glob("*.sql"))
                if not versions or len(set(versions)) != len(versions):
                    raise ValueError(f"missing or duplicate migration versions in {directory}")
                print(engine, ",".join(map(str, versions)), file=schemas)
        result.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision", help="previous commit or reference, e.g. HEAD^1")
    parser.add_argument("destination", type=Path, help="new directory for the binary and schema lists")
    args = parser.parse_args()
    build(args.revision, args.destination.resolve())
