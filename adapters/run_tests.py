#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the framework adapters' tests against a running oliviadb-server.

    OLIVIADB_SERVER_URL=http://127.0.0.1:8080 OLIVIADB_API_KEY=... OLIVIADB_ADMIN_KEY=... \
        python3 adapters/run_tests.py [adapter ...] [--venvs DIR]

Python adapters get one virtual environment each (created once under --venvs, default
target-sdk/venvs), with the local oliviadb-client and the adapter installed with its pinned
framework versions; TypeScript adapters run with node --test after npm install; Java
adapters with mvn test after the local oliviadb-client is installed into ~/.m2.
Exit status: the number of adapters whose tests failed.
"""

import os
import pathlib
import re
import shutil
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
SDK = HERE.parent
PY = sorted(p.name for p in HERE.iterdir() if (p / "pyproject.toml").exists())
TS = sorted(p.name for p in HERE.iterdir() if (p / "package.json").exists())
JAVA = sorted(p.name for p in HERE.iterdir() if (p / "pom.xml").exists())


def run(cmd, cwd=None, env=None):
    print("+", " ".join(map(str, cmd)), flush=True)
    return subprocess.run(cmd, cwd=cwd, env=env).returncode


# Installing reaches the package index: not with the test server's CA as the only trusted one
# (tools/test-server.sh sets these for the clients under test).
INSTALL_ENV = {k: v for k, v in os.environ.items() if k not in ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")}


def python(name, venvs):
    v = venvs / name
    py = v / "bin" / "python"
    meta = (HERE / name / "pyproject.toml").read_text()
    # [tool.oliviadb] python = "3.13": a framework that does not run on the default Python gets
    # that version through uv.
    want = re.search(r'\[tool\.oliviadb\][^\[]*?python\s*=\s*"([0-9.]+)"', meta, re.S)
    pinned = HERE / name / "requirements-test.txt"
    latest = bool(os.environ.get("OLIVIADB_LATEST"))
    # Every adapter runs on exactly its pins; a missing file is an error, not a fallback to
    # whatever the index serves today.
    if not pinned.exists() and not latest:
        print(f"{name}: no requirements-test.txt (see CONTRIBUTING.md, Refreshing the pins)")
        return 1
    # A venv kept from an earlier run is rebuilt when the pins changed or when it was last
    # installed unpinned (a stale venv hid a framework release that broke the tests).
    stamp = v / "requirements-test.installed"
    wanted = "latest" if latest else pinned.read_text()
    if py.exists() and (not stamp.exists() or stamp.read_text() != wanted):
        shutil.rmtree(v)
    if not py.exists():
        cmd = (
            ["uv", "venv", "-q", "-p", want.group(1), str(v)]
            if want
            else [os.environ.get("OLIVIADB_PYTHON", sys.executable), "-m", "venv", str(v)]
        )
        if run(cmd, env=INSTALL_ENV):
            return 1
    extras = "[test]" if "optional-dependencies" in meta and "test =" in meta else ""
    pkgs = ["-e", str(SDK / "oliviadb-client"), "-e", f"{HERE / name}{extras}"]
    inst = ["uv", "pip", "install", "-q", "-p", str(py)] if want else [str(py), "-m", "pip", "install", "-q"]
    # An adapter with requirements-test.txt runs on exactly those versions (every hash
    # checked); the adapter and the client then go in without dependencies of their own.
    # OLIVIADB_LATEST=1 (the nightly adapters-latest workflow) installs the newest releases the
    # adapter's own pyproject.toml allows instead: no pins, to see a framework release break
    # before the pins are refreshed.
    if not latest:
        if run([*inst, "--require-hashes", "-r", str(pinned)], env=INSTALL_ENV):
            return 1
        pkgs = ["--no-deps", *pkgs]
    if latest:
        inst = [*inst, "--upgrade"]
    if run(inst + pkgs, env=INSTALL_ENV):
        return 1
    if latest:
        # What "latest" was today, for the log.
        run(["uv", "pip", "list", "-p", str(py)] if want else [str(py), "-m", "pip", "list"], env=INSTALL_ENV)
    stamp.write_text(wanted)
    # An adapter whose standard tests are pytest classes (langchain-tests) says so in its pyproject.
    if "[tool.pytest.ini_options]" in meta:
        return run([str(py), "-m", "pytest", "tests", "-v"], cwd=HERE / name)
    return run([str(py), "-m", "unittest", "discover", "-s", "tests", "-v"], cwd=HERE / name)


def typescript(name):
    d = HERE / name
    if run(["npm", "install", "--no-audit", "--no-fund", "-s"], cwd=d, env=INSTALL_ENV):
        return 1
    return run(["npm", "test", "-s"], cwd=d)


def java(name):
    if run(["mvn", "-q", "-B", "install", "-DskipTests"], cwd=SDK / "oliviadb-client"):
        return 1
    return run(["mvn", "-q", "-B", "test"], cwd=HERE / name)


def main():
    args = sys.argv[1:]
    venvs = pathlib.Path("target-sdk/venvs")
    if "--venvs" in args:
        i = args.index("--venvs")
        venvs = pathlib.Path(args[i + 1])
        del args[i : i + 2]
    venvs = venvs.resolve()
    venvs.mkdir(parents=True, exist_ok=True)
    want = args or PY + TS + JAVA
    failed = []
    for name in want:
        if name in PY:
            rc = python(name, venvs)
        elif name in TS:
            rc = typescript(name)
        elif name in JAVA:
            rc = java(name)
        else:
            print(f"unknown adapter {name}")
            rc = 1
        print(f"== {name}: {'ok' if rc == 0 else 'FAILED'}", flush=True)
        if rc:
            failed.append(name)
    print("failed:", failed or "none")
    sys.exit(len(failed))


if __name__ == "__main__":
    main()
