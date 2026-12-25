# SPDX-License-Identifier: Apache-2.0
# Source this file: it finds OliviaDB's embedded engine library for the tests of oliviadb.embedded and
# exports OLIVIADB_EMBEDDED_LIB (its file) and OLIVIADB_REQUIRE_EMBEDDED=1. The library comes from, in order:
#   OLIVIADB_EMBEDDED_LIB already set  that file
#   OLIVIADB_CORE=<dir>                the core repository (default ../oliviadb when it exists): built there
#                                      (OLIVIADB_TARGET: its cargo target directory)
#   OLIVIADB_EMBEDDED_RELEASE=<tag>    the core's GitHub Release (default: the latest), with gh: the archive of
#                                      this platform, checked against SHA256SUMS
# Anything else stops check.sh: the embedded tests do not pass by being skipped.

oliviadb_embedded_platform() {
  _os=$(uname -s); _m=$(uname -m)
  case "$_m" in arm64|aarch64) _m=aarch64 ;; x86_64|amd64) _m=x86_64 ;; esac
  case "$_os" in
    Linux) echo "$_m-unknown-linux-gnu" ;;
    Darwin) echo "$_m-apple-darwin" ;;
    *) echo "embedded-lib: no release archive of liboliviadb_embedded_ffi for $_os" >&2; return 1 ;;
  esac
}

if [ -n "${OLIVIADB_EMBEDDED_LIB:-}" ]; then
  :
elif [ -f "${OLIVIADB_CORE:-../oliviadb}/Cargo.toml" ]; then
  _core=${OLIVIADB_CORE:-../oliviadb}
  _target=${OLIVIADB_TARGET:-$_core/target}
  cargo build -q --release --manifest-path "$_core/Cargo.toml" --target-dir "$_target" -p oliviadb-embedded-ffi
  for _f in "$_target"/release/liboliviadb_embedded_ffi.so "$_target"/release/liboliviadb_embedded_ffi.dylib; do
    [ -f "$_f" ] && OLIVIADB_EMBEDDED_LIB=$(cd "$(dirname "$_f")" && pwd)/$(basename "$_f")
  done
else
  _plat=$(oliviadb_embedded_platform)
  _dir=$(mktemp -d)
  _prev_trap=$(trap -p EXIT | sed "s/^trap -- '//; s/' EXIT$//")
  trap "rm -rf '$_dir'; ${_prev_trap:-:}" EXIT
  if [ -n "${OLIVIADB_EMBEDDED_RELEASE:-}" ]; then _tag=$OLIVIADB_EMBEDDED_RELEASE; else
    _tag=$(gh release view --repo OliviaDB/oliviadb --json tagName --jq .tagName); fi
  gh release download "$_tag" --repo OliviaDB/oliviadb --dir "$_dir" \
    --pattern "oliviadb-$_tag-$_plat.tar.gz" --pattern SHA256SUMS
  (cd "$_dir" && grep " \./oliviadb-$_tag-$_plat.tar.gz\$" SHA256SUMS | (sha256sum -c 2>/dev/null || shasum -a 256 -c))
  tar -xzf "$_dir/oliviadb-$_tag-$_plat.tar.gz" -C "$_dir"
  for _f in "$_dir/oliviadb-$_tag-$_plat"/liboliviadb_embedded_ffi.*; do
    case "$_f" in *.so|*.dylib) OLIVIADB_EMBEDDED_LIB=$_f ;; esac
  done
fi
if [ -z "${OLIVIADB_EMBEDDED_LIB:-}" ] || [ ! -f "$OLIVIADB_EMBEDDED_LIB" ]; then
  echo "embedded-lib: no liboliviadb_embedded_ffi found (set OLIVIADB_EMBEDDED_LIB, OLIVIADB_CORE or OLIVIADB_EMBEDDED_RELEASE)" >&2
  exit 1
fi
export OLIVIADB_EMBEDDED_LIB OLIVIADB_REQUIRE_EMBEDDED=1
echo "embedded-lib: $OLIVIADB_EMBEDDED_LIB" >&2
