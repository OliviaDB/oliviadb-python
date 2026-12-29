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
# OLIVIADB_REQUIRE_LIVE=1 (the runs before a push and before a release): a test that is skipped for
# want of a server, an image or a library makes the run red. tools/allowed-skips.txt names the skips
# that stay, each with its reason; tools/check_skips.py compares the output of this script with it.
if [ "${OLIVIADB_REQUIRE_LIVE:-}" = 1 ]; then
  : "${OLIVIADB_IMAGE:?OLIVIADB_REQUIRE_LIVE=1 needs OLIVIADB_IMAGE, an image of OliviaDB built from the core under test}"
  if [ -z "${OLIVIADB_SKIP_LOG:-}" ]; then
    python3 -m unittest tools/test_check_skips.py
    _log=$(mktemp)
    _rc=$(mktemp)
    { rc=0; OLIVIADB_SKIP_LOG=$_log sh ./check.sh 2>&1 || rc=$?; echo "$rc" >"$_rc"; } | tee "$_log"
    rc=$(cat "$_rc")
    [ "$rc" != 0 ] || python3 tools/check_skips.py "$_log" . || rc=1
    rm -f "$_log" "$_rc"
    exit "$rc"
  fi
else
  echo "check.sh: without OLIVIADB_REQUIRE_LIVE=1 a test without its server, image or library is skipped"
fi
step() { printf '\n== %s\n' "$*"; }
step "REUSE compliance"
# At release preparation (a release-* branch): no CHANGELOG entry of the next trunk was carried into the
# section being released without its change (tools/check_carried_entries.py).
python3 -m unittest tools/test_check_carried_entries.py
# The release SBOM describes the built packages (tools/release-sbom.py, OliviaDB/oliviadb#1123).
python3 -B tools/test_release_sbom.py
case "$(git rev-parse --abbrev-ref HEAD)" in release-*) git fetch -q origin && python3 tools/check_carried_entries.py ;; esac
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
python3 tools/check_large_files.py
python3 tools/check_api_docs.py --stats
python3 -m unittest tools/test_free_port.py tools/test_spawn_server.py tools/test_adapter_docs.py tools/test_project_urls.py tools/test_release_publishers.py tools/test_check_large_files.py tools/test_release_guard.py tools/test_check_api_docs.py
MYPYPATH=oliviadb-client/src "$VENVS/lint/bin/mypy" --strict oliviadb-client/src/oliviadb oliviadb-dli/src/oliviadb_dli tools/dli_wheels.py tools/embedded_wheels.py oliviadb-client/tests/typecheck_aio.py
# Everything from here on builds, installs and tests a copy of the tree (the files git knows, and
# new ones it does not ignore): building writes egg-info, build/ and native libraries into the
# directory built, and an egg-info left in oliviadb-client/src makes pytest load the plugin twice
# (OliviaDB/oliviadb#1082). The last step compares the checkout with what it was here.
_checkout=$PWD
for _v in OLIVIADB_CORE OLIVIADB_TARGET OLIVIADB_DLI_LIB OLIVIADB_EMBEDDED_LIB; do
  eval "_p=\${$_v:-}"
  case "$_p" in "" | /*) ;; *) eval "export $_v=\"\$_checkout/\$_p\"" ;; esac
done
if [ -z "${OLIVIADB_CORE:-}" ] && [ -f ../oliviadb/Cargo.toml ]; then export OLIVIADB_CORE="$_checkout/../oliviadb"; fi
# What the checkout holds, ignored files too; the environments and the caches of the tools apart.
tree_files() { git -C "$_checkout" status --porcelain --ignored | grep -vE '\.venvs|__pycache__|\.mypy_cache|\.ruff_cache' || true; }
_before=$(tree_files)
# The adapters' environments are editable installs of this copy and are used after this script (by the
# documentation's examples and other repositories' tests), so the copy stays, beside them.
_tree=$VENVS/tree
rm -rf "$VENVS/tree"
mkdir -p "$_tree"
git ls-files -z --cached --others --exclude-standard | tar -cf - --null -T - | tar -xf - -C "$_tree"
cd "$_tree"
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
python3 tools/check_api_docs.py --doctest-live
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
  "$_py" -m unittest -v test_basic test_randomizer test_call_layout test_replace test_call_group test_connect_options test_ops_scenarios)
env -u OLIVIADB_DLI_LIB "$_py" tools/check_api_docs.py --doctest-dli
# Where no wheel fits pip builds the sdist: that stops and says why (OliviaDB/oliviadb#943).
env -u SSL_CERT_FILE -u REQUESTS_CA_BUNDLE python3 tools/check_sdist_refuses.py "$VENVS/dli/bin/python" oliviadb-dli oliviadb-embedded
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
  env -u OLIVIADB_EMBEDDED_LIB OLIVIADB_REQUIRE_EMBEDDED=1 "$_py" -m unittest -v test_embedded &&
  env -u OLIVIADB_EMBEDDED_LIB "$_py" "$_tree/tools/check_api_docs.py" --doctest-embedded)
rm -rf "$_t"
step adapters
python3 adapters/run_tests.py --venvs "$VENVS"
step "client tests that need pytest and pydantic"
(cd oliviadb-client && PYTHONPATH=src "$VENVS/langchain/bin/python" -m unittest -v tests.test_constraints tests.test_model_types tests.test_pytest_plugin)
step "adapter types"
for d in adapters/*/src; do
  a=$(basename "$(dirname "$d")")
  "$VENVS/lint/bin/mypy" --python-executable "$VENVS/$a/bin/python" "$d"
done
step "the checkout is as it was"
cd "$_checkout"
if [ "$(tree_files)" != "$_before" ]; then
  echo "check.sh: files appeared in or left the checkout:"
  tree_files
  exit 1
fi
echo
echo "check.sh: all checks passed"
