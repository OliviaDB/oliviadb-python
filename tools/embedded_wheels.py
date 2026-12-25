#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The platform wheels of oliviadb-embedded, each carrying liboliviadb_embedded_ffi of the core's release.

    tools/embedded_wheels.py X.Y.Z OUT_DIR [--archives DIR]

The core's GitHub Release vX.Y.Z (with gh; or the archives and SHA256SUMS already in DIR) gives, per
platform, oliviadb-vX.Y.Z-<target>.tar.gz; each archive is checked against SHA256SUMS, its library goes to
oliviadb-embedded/src/oliviadb/_native/, its LICENSE.md and its licence list for the library to
oliviadb-embedded/LICENSE-native.md and THIRD_PARTY-native.md, and a wheel is built and tagged for the
library (the tags of tools/dli_wheels.py). Also the sdist (without a library). Stops when any platform is
missing.

    tools/embedded_wheels.py --local LIB OUT_DIR

One wheel for this machine from a library built here (check.sh)."""

from __future__ import annotations

import hashlib
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

from dli_wheels import WHEEL_TOOL, platform_tag, run

ROOT = pathlib.Path(__file__).resolve().parent.parent
PKG = ROOT / "oliviadb-embedded"
LIBDIR = PKG / "src/oliviadb/_native"
TARGETS = {
    "x86_64-unknown-linux-gnu": ("liboliviadb_embedded_ffi.so", "x86_64"),
    "aarch64-unknown-linux-gnu": ("liboliviadb_embedded_ffi.so", "aarch64"),
    "aarch64-apple-darwin": ("liboliviadb_embedded_ffi.dylib", "arm64"),
    "x86_64-apple-darwin": ("liboliviadb_embedded_ffi.dylib", "x86_64"),
}


def clean() -> None:
    for f in LIBDIR.glob("*"):
        if f.name != "__init__.py":
            f.unlink()
    for name in ("LICENSE-native.md", "THIRD_PARTY-native.md", "RUST-STD-native.html"):
        (PKG / name).unlink(missing_ok=True)
    shutil.rmtree(PKG / "build", ignore_errors=True)


def wheel(
    lib: pathlib.Path, arch: str, licence: pathlib.Path | None, third: pathlib.Path | None, out: pathlib.Path
) -> None:
    clean()
    shutil.copy(lib, LIBDIR / lib.name)
    if licence:
        shutil.copy(licence, PKG / "LICENSE-native.md")
    if third:
        shutil.copy(third, PKG / "THIRD_PARTY-native.md")
        shutil.copy(third.parent / "COPYRIGHT-rust-std.html", PKG / "RUST-STD-native.html")
    tag = platform_tag(lib, arch)
    with tempfile.TemporaryDirectory() as t:
        run(["uv", "build", "--wheel", "--out-dir", t, str(PKG)])
        (whl,) = pathlib.Path(t).glob("*.whl")
        run(
            [
                *WHEEL_TOOL,
                "tags",
                "--remove",
                "--python-tag",
                "py3",
                "--abi-tag",
                "none",
                "--platform-tag",
                tag,
                str(whl),
            ]
        )
        (tagged,) = pathlib.Path(t).glob("*.whl")
        shutil.move(str(tagged), out / tagged.name)
        print(f"embedded_wheels: {tagged.name}")
    clean()


def _pkg_version(pkg: pathlib.Path) -> str:
    # A pattern, not tomllib: the tests run these tools on Python 3.10 too.
    found = re.search(r'^version = "([^"]+)"', (pkg / "pyproject.toml").read_text(), re.M)
    return found.group(1) if found else ""


def main() -> None:
    args = sys.argv[1:]
    if not args or args[0] in ("-h", "--help"):
        print(__doc__, file=sys.stderr)
        sys.exit(0 if args and args[0] in ("-h", "--help") else 2)
    if args[:1] == ["--local"]:
        if len(args) != 3:
            print("usage: tools/embedded_wheels.py --local LIB OUT_DIR", file=sys.stderr)
            sys.exit(2)
        lib, out = pathlib.Path(args[1]).resolve(), pathlib.Path(args[2]).resolve()
        out.mkdir(parents=True, exist_ok=True)
        arch = subprocess.check_output(["uname", "-m"], text=True).strip()
        arch = {"aarch64": "aarch64", "arm64": "arm64", "x86_64": "x86_64"}[arch]
        if sys.platform == "darwin":
            arch = "arm64" if arch in ("arm64", "aarch64") else arch
        elif arch == "arm64":
            arch = "aarch64"
        wheel(lib, arch, None, None, out)
        return
    if len(args) < 2 or args[0].startswith("-") or ("--archives" in args and args.index("--archives") + 1 >= len(args)):
        print("usage: tools/embedded_wheels.py X.Y.Z OUT_DIR [--archives DIR]", file=sys.stderr)
        sys.exit(2)
    version, out = args[0], pathlib.Path(args[1]).resolve()
    pkg_ver = _pkg_version(PKG)
    if version != pkg_ver:
        sys.exit(f"embedded_wheels: core version {version} does not match {PKG.name}/pyproject.toml ({pkg_ver})")
    tag = f"v{version}"
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as t:
        work = pathlib.Path(t)
        src = pathlib.Path(args[args.index("--archives") + 1]).resolve() if "--archives" in args else work
        if "--archives" not in args:
            run(
                [
                    "gh",
                    "release",
                    "download",
                    tag,
                    "--repo",
                    "OliviaDB/oliviadb",
                    "--dir",
                    str(work),
                    "--pattern",
                    "SHA256SUMS",
                ]
            )
        sums = {}
        for line in (src / "SHA256SUMS").read_text().splitlines():
            h, name = line.split(maxsplit=1)
            sums[name.removeprefix("./").lstrip("*")] = h
        for target, (libname, arch) in TARGETS.items():
            archive = f"oliviadb-{tag}-{target}.tar.gz"
            if "--archives" not in args:
                run(
                    [
                        "gh",
                        "release",
                        "download",
                        tag,
                        "--repo",
                        "OliviaDB/oliviadb",
                        "--dir",
                        str(work),
                        "--pattern",
                        archive,
                    ]
                )
                # What the core's release workflow built on that tag (GitHub artifact attestation),
                # not only what SHA256SUMS of the same release says.
                run(
                    [
                        "gh",
                        "attestation",
                        "verify",
                        str(work / archive),
                        "--repo",
                        "OliviaDB/oliviadb",
                        "--signer-workflow",
                        "OliviaDB/oliviadb/.github/workflows/release.yml",
                        "--source-ref",
                        f"refs/tags/{tag}",
                    ]
                )
            data = (src / archive).read_bytes()
            if sums.get(archive) != hashlib.sha256(data).hexdigest():
                sys.exit(f"embedded_wheels: {archive} does not match SHA256SUMS")
            x = work / target
            with tarfile.open(src / archive) as tf:
                tf.extractall(x, filter="data")
            d = x / f"oliviadb-{tag}-{target}"
            if not (d / libname).is_file():
                sys.exit(f"embedded_wheels: {archive} has no {libname}")
            wheel(d / libname, arch, d / "LICENSE.md", d / "THIRD_PARTY_LICENSES-embedded-ffi.txt", out)
    run(["uv", "build", "--sdist", "--out-dir", str(out), str(PKG)])


if __name__ == "__main__":
    main()
