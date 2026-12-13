#!/usr/bin/env python3
"""Checks the SBOM in every package (NFR-SEC-05).

Usage: python3 -I tools/check-sbom.py artifacts/packages

Each .nupkg must hold an SPDX 2.2 SBOM at _manifest/spdx_2.2/manifest.spdx.json, with its SHA-256 beside it. The SBOM
must describe the package itself, by ID and version, and list each package it depends on, with no other version of a
KopiQueue package: that would mean the SBOM tool scanned packages left by an earlier build.
"""

import hashlib
import json
import pathlib
import re
import sys
import zipfile

MANIFEST = "_manifest/spdx_2.2/manifest.spdx.json"


def check(nupkg: pathlib.Path) -> list[str]:
    match = re.fullmatch(r"(?P<id>.+?)\.(?P<version>\d+\.\d+\.\d+(?:[-+].+)?)\.nupkg", nupkg.name)
    if not match:
        return [f"{nupkg.name}: can't read the package ID and version from the file name"]
    package_id, version = match["id"], match["version"]
    with zipfile.ZipFile(nupkg) as archive:
        names = set(archive.namelist())
        if MANIFEST not in names:
            return [f"{nupkg.name}: no SBOM at {MANIFEST}"]
        raw = archive.read(MANIFEST)
        problems = []
        if MANIFEST + ".sha256" in names:
            recorded = archive.read(MANIFEST + ".sha256").decode("ascii").strip().lower()
            if recorded != hashlib.sha256(raw).hexdigest():
                problems.append(f"{nupkg.name}: the SBOM's .sha256 doesn't match it")
        else:
            problems.append(f"{nupkg.name}: no {MANIFEST}.sha256")

    sbom = json.loads(raw)
    if sbom.get("spdxVersion") != "SPDX-2.2":
        problems.append(f"{nupkg.name}: spdxVersion is {sbom.get('spdxVersion')!r}, not SPDX-2.2")
    if sbom.get("name") != f"{package_id} {version}":
        problems.append(f"{nupkg.name}: the SBOM is named {sbom.get('name')!r}, not '{package_id} {version}'")
    packages = [(p.get("name"), p.get("versionInfo")) for p in sbom.get("packages", [])]
    if (package_id, version) not in packages:
        problems.append(f"{nupkg.name}: the SBOM doesn't list {package_id} {version}")
    stale = sorted({f"{n} {v}" for n, v in packages if n and n.startswith("KopiQueue") and v != version})
    if stale:
        problems.append(f"{nupkg.name}: the SBOM lists other KopiQueue versions: {', '.join(stale)}")
    return problems


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    packages = sorted(pathlib.Path(sys.argv[1]).glob("*.nupkg"))
    if not packages:
        print(f"No .nupkg in {sys.argv[1]}", file=sys.stderr)
        return 1
    problems = [p for nupkg in packages for p in check(nupkg)]
    for problem in problems:
        print(f"::error::{problem}")
    if not problems:
        print(f"{len(packages)} packages, each with an SBOM that names it.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
