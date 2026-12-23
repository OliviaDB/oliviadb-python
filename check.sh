#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Everything this repository checks: lint and format (ruff), types (mypy: --strict on the
# client, the adapters in their own environments), the client's tests and every framework
# adapter's tests, against a live OliviaDB server (tools/test-server.sh: OLIVIADB_SERVER_URL,
# OLIVIADB_IMAGE or OLIVIADB_CORE, default a server built from the core at
# ../oliviadb); the DL/I binding oliviadb-dli as a wheel carrying liboliviadb_dli (tools/dli-lib.sh:
# OLIVIADB_DLI_LIB, OLIVIADB_CORE or the core's GitHub Release), installed in its own environment.
set -eu
cd "$(dirname "$0")"
step() { printf '\n== %s\n' "$*"; }
step "REUSE compliance"
if command -v reuse >/dev/null 2>&1; then reuse lint
elif command -v uvx >/dev/null 2>&1; then uvx --from 'reuse[charset-normalizer]' reuse lint
else echo "reuse not installed: skipped here (CI runs it)"; fi
VENVS=${OLIVIADB_VENVS:-$PWD/.venvs}  # absolute: later steps change directory
step lint
if [ ! -x "$VENVS/lint/bin/ruff" ] || ! cmp -s requirements-lint.txt "$VENVS/lint/requirements-lint.txt"; then
  python3 -m venv "$VENVS/lint"
  "$VENVS/lint/bin/python" -m pip install -q --disable-pip-version-check --require-hashes -r requirements-lint.txt
  cp requirements-lint.txt "$VENVS/lint/requirements-lint.txt"
fi
"$VENVS/lint/bin/ruff" check .
"$VENVS/lint/bin/ruff" format --check .
python3 tools/check_install_docs.py
python3 tools/check_publish_list.py
python3 -m unittest tools/test_free_port.py tools/test_spawn_server.py tools/test_adapter_docs.py tools/test_project_urls.py
MYPYPATH=oliviadb-client/src "$VENVS/lint/bin/mypy" --strict oliviadb-client/src/oliviadb oliviadb-dli/src/oliviadb_dli tools/dli_wheels.py tools/embedded_wheels.py oliviadb-client/tests/typecheck_aio.py
step "licence and NOTICE in wheels and sdists"
_dists=$(mktemp -d)
python3 -m venv "$VENVS/dist"
"$VENVS/dist/bin/python" -m pip install -q --disable-pip-version-check build
for p in oliviadb-client/pyproject.toml adapters/*/pyproject.toml; do d=${p%/pyproject.toml}; "$VENVS/dist/bin/python" -m build -q --outdir "$_dists" "$d" >/dev/null; done
for d in oliviadb-dli oliviadb-embedded; do "$VENVS/dist/bin/python" -m build -q --sdist --outdir "$_dists" "$d" >/dev/null; done
python3 tools/check_dist_licenses.py "$_dists"/*
rm -rf "$_dists"
step "decoder fuzzing (Hypothesis)"
(cd oliviadb-client && PYTHONPATH=src "$VENVS/lint/bin/python" -m unittest -v tests.test_fuzz)
step "live server"
. tools/test-server.sh
step "embedded library"
. tools/embedded-lib.sh
step oliviadb-client
(cd oliviadb-client && python3 -m unittest discover -s tests -v)
step "native example"
PYTHONPATH=oliviadb-client/src python3 examples/native_shelf.py
step oliviadb-dli
. tools/dli-lib.sh
_wheels=$(mktemp -d)
# Building and installing reach PyPI: without the test server's CA as the only trusted one.
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE python3 tools/dli_wheels.py --local "$OLIVIADB_DLI_LIB" "$_wheels"
python3 -m venv "$VENVS/dli"
python3 tools/check_dist_licenses.py "$_wheels"/*.whl
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE "$VENVS/dli/bin/python" -m pip install -q --disable-pip-version-check --force-reinstall "$_wheels"/*.whl
rm -rf "$_wheels"
# The installed wheel's copy of the library (OLIVIADB_DLI_LIB unset), required to run.
_py=$(cd "$VENVS/dli/bin" && pwd)/python
(cd oliviadb-dli/tests && env -u OLIVIADB_DLI_LIB OLIVIADB_REQUIRE_DLI=1 OLIVIADB_REQUIRE_BUNDLED=1 \
  "$_py" -m unittest -v test_basic test_randomizer test_call_layout test_replace test_call_group)
step oliviadb-embedded
# The wheel of oliviadb-embedded carrying the library, installed with the client in its own environment: the
# tests find the library in oliviadb/_native/ (OLIVIADB_EMBEDDED_LIB unset), as a user's would.
_wheels=$(mktemp -d)
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE python3 tools/embedded_wheels.py --local "$OLIVIADB_EMBEDDED_LIB" "$_wheels"
python3 -m venv "$VENVS/embedded"
python3 tools/check_dist_licenses.py "$_wheels"/*.whl
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE "$VENVS/embedded/bin/python" -m pip install -q --disable-pip-version-check --force-reinstall ./oliviadb-client
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE "$VENVS/embedded/bin/python" -m pip install -q --disable-pip-version-check --force-reinstall --no-deps "$_wheels"/*.whl
rm -rf "$_wheels"
_py=$(cd "$VENVS/embedded/bin" && pwd)/python
# (the test is run from a copy elsewhere: beside the checkout it would put the source tree first on sys.path)
_t=$(mktemp -d)
cp oliviadb-client/tests/test_embedded.py "$_t/"
(cd "$_t" && env -u OLIVIADB_EMBEDDED_LIB "$_py" -c "import oliviadb.embedded as e; p = e.library_path(); assert '_native' in str(p), p; print('embedded library:', p)" &&
  env -u OLIVIADB_EMBEDDED_LIB OLIVIADB_REQUIRE_EMBEDDED=1 "$_py" -m unittest -v test_embedded)
rm -rf "$_t"
step adapters
python3 adapters/run_tests.py --venvs "$VENVS"
step "adapter types"
for d in adapters/*/src; do
  a=$(basename "$(dirname "$d")")
  "$VENVS/lint/bin/mypy" --python-executable "$VENVS/$a/bin/python" "$d"
done
echo
echo "check.sh: all checks passed"
