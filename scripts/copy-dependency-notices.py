"""Collect attribution from the crates Cargo actually compiled for the release image.

Cargo's JSON records include build dependencies as well as runtime dependencies.
A package may keep its licence in the Git workspace root, in a LICENSES directory
or inside a vendored library. Keep the upstream paths so readers can tell them apart.
"""
import json
import re
import shutil
import sys
import tomllib
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
SUPPLEMENTS = PROJECT / "scripts/license-sources"
LICENSE = re.compile(r"^(?:licen[cs]es?|unlicense|copying)(?:$|[-_. ])", re.I)
NOTICE = re.compile(r"^(?:copyright|authors|credits|notice|third[-_. ]party[-_. ]notices?)(?:$|[-_. ])", re.I)


def license_directory(relative):
    return any(part.lower() in {"licenses", "licences"} for part in relative.parts[:-1])


def is_notice(path, base):
    if path.suffix == ".rs":  # e.g. Ruma's notice.rs message type
        return False
    return LICENSE.match(path.name) or NOTICE.match(path.name) or license_directory(path.relative_to(base))


def package_files(crate, root, license_file):
    candidates = {p for p in crate.rglob("*") if is_notice(p, crate) and p.is_file()}
    directory = crate
    while directory != root:
        directory = directory.parent
        candidates.update(p for p in directory.iterdir() if is_notice(p, directory) and p.is_file())
    if license_file:
        candidates.add(license_file)
    for path in candidates:
        if not path.resolve().is_relative_to(root) or not path.is_file():
            raise ValueError(f"Invalid attribution file {path} in {crate}")
    return candidates


def collect(output, records):
    revisions = json.loads((SUPPLEMENTS / "revisions.json").read_text())
    manifests = {record["package_id"]: Path(record["manifest_path"]) for record in records
                 if record["reason"] == "compiler-artifact"}
    if PROJECT / "crates/asaroton/Cargo.toml" not in manifests.values():
        raise ValueError("No built Asaroton binary in the supplied Cargo build report")
    output.mkdir(parents=True, exist_ok=True)
    index = []
    for package_id, manifest in sorted(manifests.items()):
        crate = manifest.parent
        if crate.parent == PROJECT / "crates":
            continue  # Asaroton's own LICENSE and NOTICE are installed by the Dockerfile
        package = tomllib.loads(manifest.read_text())["package"]
        name = package["name"]
        version = package_id.rsplit("#", 1)[1].rsplit("@", 1)[-1]
        root = crate
        if package_id.startswith("git+"):
            root = next(p for p in (crate, *crate.parents) if (p / ".git").exists())
            workspace = tomllib.loads((root / "Cargo.toml").read_text()).get("workspace", {}).get("package", {})
            for field in ("license", "license-file"):
                if package.get(field) == {"workspace": True}:
                    package[field] = workspace[field]
                    if field == "license-file":
                        package[field] = str(root / package[field])
        license_file = (crate / package["license-file"]).resolve() if package.get("license-file") else None
        files = package_files(crate, root, license_file)
        folder = Path("musivum") if name == "musivum" else Path("dependencies") / f"{name}-{version}"
        destination = output / folder
        destination.mkdir(parents=True)  # fail on two sources with the same package and version
        for path in sorted(files):
            target = destination / path.relative_to(root)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
        entry = {"name": name, "version": version, "package_id": package_id, "directory": str(folder),
                 "license": package.get("license") or str(license_file.relative_to(root))}
        # A licence inside a bundled subcomponent cannot stand in for the crate's own licence.
        primary = license_file is not None or any(
            (LICENSE.match(path.name) and path.parent in (crate, *crate.parents))
            or (path.is_relative_to(crate) and path.relative_to(crate).parts[0].lower() in {"licenses", "licences"})
            for path in files
        )
        if not primary:
            vcs = crate / ".cargo_vcs_info.json"
            revision = json.loads(vcs.read_text())["git"]["sha1"] if vcs.is_file() else None
            supplement = revisions.get(revision)
            if not supplement:
                raise ValueError(f"No reviewed licence text for {package_id} from {revision}")
            if supplement == "Apache-2.0":
                if package.get("license") != "Apache-2.0 OR MIT":
                    raise ValueError(f"Licence options changed for {package_id}")
                shutil.copyfile(PROJECT / "LICENSE", destination / "LICENSE-APACHE")
                entry["selected_license"] = "Apache-2.0"
            else:
                shutil.copytree(SUPPLEMENTS / supplement, destination, dirs_exist_ok=True)
            entry["upstream_revision"] = revision
        if name in {"as_variant", "libm", "ring"}:
            # Convey the MPL source for as_variant. libm and ring also retain
            # third-party copyright and permission notices in source headers.
            archive = crate.parents[2] / "cache" / crate.parent.name / f"{name}-{version}.crate"
            shutil.copyfile(archive, destination / archive.name)
        index.append(entry)
    (output / "dependencies.json").write_text(json.dumps(index, indent=2) + "\n")


if __name__ == "__main__":
    collect(Path(sys.argv[1]), map(json.loads, sys.stdin))
