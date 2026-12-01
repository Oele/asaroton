#!/usr/bin/env python3
"""Every crate replaced in Cargo.toml's [patch.crates-io] must really be the replacement in
Cargo.lock: a lock entry of that name from crates.io means the patch was dropped (cargo only
warns, "was not used in the crate graph"), for example when crates.io has a newer version
than the patched copy and a `cargo update` takes it. For musivum's rtc-* copies that would
build the SFU without its RTP and codec fixes, unnoticed. Exits 1 and says which."""
import sys, tomllib
from pathlib import Path

root = Path(__file__).resolve().parent.parent
manifest = tomllib.loads((root / "Cargo.toml").read_text())
lock = tomllib.loads((root / "Cargo.lock").read_text())
patches = manifest.get("patch", {}).get("crates-io", {})
bad = []
for name, spec in patches.items():
    entries = [p for p in lock.get("package", []) if p["name"] == name]
    if not entries:
        bad.append(f"{name}: not in Cargo.lock at all")
        continue
    want = spec.get("git") if isinstance(spec, dict) else None
    for p in entries:
        src = p.get("source", "")
        if want and not src.startswith("git+" + want):
            bad.append(f"{name} {p['version']}: from {src or 'the workspace'}, not the patch ({want})")
if bad:
    print("Patched crates not used as patched (see [patch.crates-io] in Cargo.toml):", file=sys.stderr)
    for b in bad:
        print("  " + b, file=sys.stderr)
    sys.exit(1)
