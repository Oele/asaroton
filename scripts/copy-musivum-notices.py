"""Copy the notices from the Musivum checkout used by this Cargo build."""
import json
import shutil
import subprocess
import sys
from pathlib import Path

crate_dirs = {
    Path(record["manifest_path"]).parent
    for record in map(json.loads, sys.stdin)
    if record["reason"] == "compiler-artifact"
    and record["target"]["name"] == "musivum"
    and "lib" in record["target"]["kind"]
}
if len(crate_dirs) != 1:
    sys.exit(f"Expected one built Musivum crate, found {len(crate_dirs)}")

root = subprocess.check_output(
    ["git", "-C", crate_dirs.pop(), "rev-parse", "--show-toplevel"], text=True
)
checkout = Path(root.rstrip("\n"))
destination = Path(sys.argv[1])
destination.mkdir(parents=True, exist_ok=True)
for name in ("LICENSE", "NOTICE"):
    shutil.copyfile(checkout / name, destination / name)
