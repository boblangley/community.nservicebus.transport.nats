#!/usr/bin/env python3
"""Verify every NuGet package in packages.lock.json carries an approved license, offline."""

import json
import os
import pathlib
import subprocess
import sys
import xml.etree.ElementTree as ET

ALLOWED_EXPRESSIONS = {
    "Apache-2.0",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "ISC",
    "MIT",
    "MIT OR Apache-2.0",
    "MS-PL",
}

# Particular Software packages ship their license as a bundled LICENSE.md file rather than an SPDX expression.
ALLOWED_FILE_LICENSE_PREFIXES = (
    "nservicebus",
    "particular.approvals",
)


def nuget_cache_dir() -> pathlib.Path:
    env_dir = os.environ.get("NUGET_PACKAGES")
    if env_dir:
        return pathlib.Path(env_dir)
    try:
        out = subprocess.check_output(
            ["dotnet", "nuget", "locals", "global-packages", "--list"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        for line in out.splitlines():
            if "global-packages:" in line:
                path_str = line.split("global-packages:", 1)[1].strip()
                if path_str:
                    return pathlib.Path(path_str)
    except (FileNotFoundError, subprocess.CalledProcessError):
        pass
    return pathlib.Path.home() / ".nuget" / "packages"


def read_nuspec_license(nuspec: pathlib.Path) -> tuple[str | None, str | None]:
    root = ET.fromstring(nuspec.read_text(encoding="utf-8-sig"))
    ns = {"n": root.tag.split("}")[0].strip("{")} if "}" in root.tag else {}
    pref = "n:" if ns else ""
    lic_el = root.find(f".//{pref}metadata/{pref}license", ns)
    if lic_el is not None:
        return lic_el.attrib.get("type"), (lic_el.text or "").strip()
    url_el = root.find(f".//{pref}metadata/{pref}licenseUrl", ns)
    if url_el is not None:
        return "url", (url_el.text or "").strip()
    return None, None


def main() -> int:
    root = pathlib.Path.cwd()
    cache = nuget_cache_dir()
    lockfiles = sorted(root.rglob("packages.lock.json"))
    if not lockfiles:
        print("check_licenses: no packages.lock.json files found", file=sys.stderr)
        return 1

    packages: set[tuple[str, str]] = set()
    for lf in lockfiles:
        data = json.loads(lf.read_text(encoding="utf-8"))
        for entries in data.get("dependencies", {}).values():
            for name, meta in entries.items():
                if meta.get("type") == "Project":
                    continue
                resolved = meta.get("resolved")
                if resolved:
                    packages.add((name.lower(), resolved.lower()))

    failures: list[str] = []
    for name, ver in sorted(packages):
        nuspec = cache / name / ver / f"{name}.nuspec"
        if not nuspec.exists():
            failures.append(f"{name}@{ver}: missing nuspec in {cache} (run task restore first)")
            continue
        lic_type, lic_val = read_nuspec_license(nuspec)
        if lic_type == "expression" and lic_val in ALLOWED_EXPRESSIONS:
            continue
        if lic_type == "file" and lic_val == "LICENSE.md" and any(
            name == p or name.startswith(f"{p}.") for p in ALLOWED_FILE_LICENSE_PREFIXES
        ):
            continue
        failures.append(f"{name}@{ver}: disallowed or unrecognized license ({lic_type}:{lic_val})")

    if failures:
        print("check_licenses: policy failures:", file=sys.stderr)
        for item in failures:
            print(f"  - {item}", file=sys.stderr)
        return 1

    print(f"licenses of {len(packages)} locked NuGet packages are allowed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
