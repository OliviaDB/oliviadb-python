#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The platform wheels of oliviadb-dli, each carrying liboliviadb_dli of the core's release.

    tools/dli_wheels.py X.Y.Z OUT_DIR [--archives DIR]

The core's GitHub Release vX.Y.Z (with gh; or the archives and SHA256SUMS already in DIR)
gives, per platform, oliviadb-vX.Y.Z-<target>.tar.gz; each archive is checked against
SHA256SUMS, its library goes to oliviadb-dli/src/oliviadb_dli/lib/, its LICENSE.md and
licence list for the library and Rust's notices to oliviadb-dli/LICENSE-native.md,
THIRD_PARTY-native.md and RUST-STD-native.html, and a wheel is
built and tagged for the library: manylinux_2_<N> from the newest GLIBC_2.<N> symbol version
the ELF file needs, macosx_<major>_<minor> from the Mach-O file's minimum OS version. Also the
sdist (without a library). Stops when any platform is missing.

    tools/dli_wheels.py --local LIB OUT_DIR

One wheel for this machine from a library built here (check.sh)."""

from __future__ import annotations

import hashlib
import pathlib
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
PKG = ROOT / "oliviadb-dli"
LIBDIR = PKG / "src/oliviadb_dli/lib"
TARGETS = {
    "x86_64-unknown-linux-gnu": ("liboliviadb_dli.so", "x86_64"),
    "aarch64-unknown-linux-gnu": ("liboliviadb_dli.so", "aarch64"),
    "aarch64-apple-darwin": ("liboliviadb_dli.dylib", "arm64"),
    "x86_64-apple-darwin": ("liboliviadb_dli.dylib", "x86_64"),
}
WHEEL_TOOL = ["uv", "tool", "run", "--from", "wheel==0.45.1", "wheel"]


def run(cmd: list[str], **kw: object) -> None:
    print("$", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, **kw)  # type: ignore[call-overload]


def elf_tag(data: bytes, arch: str) -> str:
    versions = [tuple(int(x) for x in m.split(b".")) for m in re.findall(rb"GLIBC_2\.([0-9]+(?:\.[0-9]+)?)", data)]
    if not versions:
        sys.exit("dli_wheels: the ELF library names no GLIBC_2.* version")
    minor = max(v[0] for v in versions)
    return f"manylinux_2_{minor}_{arch}"


def macho_tag(data: bytes, arch: str) -> str:
    magic = struct.unpack_from("<I", data, 0)[0]
    if magic != 0xFEEDFACF:
        sys.exit(f"dli_wheels: not a 64-bit little-endian Mach-O file (magic {magic:#x})")
    ncmds = struct.unpack_from("<I", data, 16)[0]
    off = 32
    for _ in range(ncmds):
        cmd, size = struct.unpack_from("<II", data, off)
        if cmd == 0x32:  # LC_BUILD_VERSION: platform, minos, sdk, ntools
            minos = struct.unpack_from("<I", data, off + 12)[0]
            break
        if cmd == 0x24:  # LC_VERSION_MIN_MACOSX: version, sdk
            minos = struct.unpack_from("<I", data, off + 8)[0]
            break
        off += size
    else:
        sys.exit("dli_wheels: the Mach-O library has no minimum OS version")
    major, minor = minos >> 16, (minos >> 8) & 0xFF
    # From macOS 11 on, the minor version is not part of the platform tag's compatibility.
    return f"macosx_{major}_{0 if major >= 11 else minor}_{arch}"


def platform_tag(lib: pathlib.Path, arch: str) -> str:
    data = lib.read_bytes()
    return elf_tag(data, arch) if data[:4] == b"\x7fELF" else macho_tag(data, arch)


def clean() -> None:
    shutil.rmtree(LIBDIR, ignore_errors=True)
    for f in ("LICENSE-native.md", "THIRD_PARTY-native.md", "RUST-STD-native.html"):
        (PKG / f).unlink(missing_ok=True)
    shutil.rmtree(PKG / "build", ignore_errors=True)


def wheel(
    lib: pathlib.Path, arch: str, licence: pathlib.Path | None, third: pathlib.Path | None, out: pathlib.Path
) -> None:
    clean()
    LIBDIR.mkdir(parents=True)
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
        print(f"dli_wheels: {tagged.name}")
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
            print("usage: tools/dli_wheels.py --local LIB OUT_DIR", file=sys.stderr)
            sys.exit(2)
        lib, out = pathlib.Path(args[1]).resolve(), pathlib.Path(args[2]).resolve()
        out.mkdir(parents=True, exist_ok=True)
        arch = {"aarch64": "aarch64", "arm64": "arm64", "x86_64": "x86_64"}[
            subprocess.check_output(["uname", "-m"], text=True).strip()
        ]
        if sys.platform == "darwin":
            arch = "arm64" if arch in ("arm64", "aarch64") else arch
        elif arch == "arm64":
            arch = "aarch64"
        wheel(lib, arch, None, None, out)
        return
    if len(args) < 2 or args[0].startswith("-") or ("--archives" in args and args.index("--archives") + 1 >= len(args)):
        print("usage: tools/dli_wheels.py X.Y.Z OUT_DIR [--archives DIR]", file=sys.stderr)
        sys.exit(2)
    version, out = args[0], pathlib.Path(args[1]).resolve()
    pkg_ver = _pkg_version(PKG)
    if version != pkg_ver:
        sys.exit(
            f"dli_wheels: requested core version {version} does not match {PKG.name}/pyproject.toml version {pkg_ver}"
        )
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
                sys.exit(f"dli_wheels: {archive} does not match SHA256SUMS")
            x = work / target
            with tarfile.open(src / archive) as tf:
                tf.extractall(x, filter="data")
            d = x / f"oliviadb-{tag}-{target}"
            if not (d / libname).is_file():
                sys.exit(f"dli_wheels: {archive} has no {libname}")
            wheel(d / libname, arch, d / "LICENSE.md", d / "THIRD_PARTY_LICENSES-dli-lib.txt", out)
    run(["uv", "build", "--sdist", "--out-dir", str(out), str(PKG)])


if __name__ == "__main__":
    main()
