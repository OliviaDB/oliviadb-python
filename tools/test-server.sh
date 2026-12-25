# SPDX-License-Identifier: Apache-2.0
# Source this file: it starts an OliviaDB server for contract tests and exports
#   OLIVIADB_SERVER_URL, OLIVIADB_API_KEY, OLIVIADB_ADMIN_KEY, and for a server built from the
#   core OLIVIADB_NATIVE_ADDR (the native protocol over TLS, ALPN oliviadb/1, with the schema
#   tools/sdk.olv), OLIVIADB_NATIVE_TLS=1, OLIVIADB_CA_FILE (the server's certificate) and
#   OLIVIADB_WRONG_CA_FILE (a certificate that did not sign it, for the handshake test)
# and stops the server when the sourcing shell exits. The server comes from, in order:
#   OLIVIADB_SERVER_URL already set  a server you run (OLIVIADB_API_KEY and OLIVIADB_ADMIN_KEY must be set)
#   OLIVIADB_IMAGE=<image>           a Docker image of OliviaDB (the published image, or one built
#                               from the core: docker build -f docker/Dockerfile .); it
#                               is given a certificate made here and served over TLS, with the
#                               same schema, native protocol and DL/I programs as below;
#                               SSL_CERT_FILE, NODE_EXTRA_CA_CERTS and JAVA_TOOL_OPTIONS
#                               are set so that the clients trust it
#   OLIVIADB_CORE=<dir>              the core repository: oliviadb-server is built from it
#                               (default ../oliviadb; OLIVIADB_TARGET: its cargo
#                               target directory, default $OLIVIADB_CORE/target)

oliviadb_sha256() { printf %s "$1" | (sha256sum 2>/dev/null || shasum -a 256) | cut -d' ' -f1; }
# A port below the system's ephemeral range, free on 127.0.0.1 and ::1: an ephemeral one could
# be handed to a client's own socket on [::1] (clients given localhost try it first), which
# then connects to itself (tools/free_port.py).
oliviadb_free_port() { python3 tools/free_port.py; }

oliviadb_wait() { # url, curl options...
  _u=$1; shift
  _i=0
  until curl -fsS "$@" "$_u/healthz" >/dev/null 2>&1; do
    if [ -n "${OLIVIADB_TEST_PID:-}" ] && ! kill -0 "$OLIVIADB_TEST_PID" 2>/dev/null; then
      echo "test-server: server process $OLIVIADB_TEST_PID exited before becoming ready" >&2
      return 1
    fi
    _i=$((_i + 1))
    if [ $_i -gt 3000 ]; then echo "test-server: no answer from $_u (5 minutes)" >&2; return 1; fi
    sleep 0.1
  done
}

# Trust the test server's certificate in every client of the build, beside the system's roots
# (which the build's own downloads need: Maven Central, PyPI, npm, GitHub): a bundle of the
# system's roots and the certificate for OpenSSL, Python and curl, Node's extra certificate,
# and the JDK's own trust store with the certificate added for the JVM.
oliviadb_trust() {
  _b="$OLIVIADB_TEST_DIR/trust.pem"
  : > "$_b"
  for _f in /etc/ssl/certs/ca-certificates.crt /etc/pki/tls/certs/ca-bundle.crt /etc/ssl/cert.pem; do
    if [ -s "$_f" ]; then cat "$_f" >> "$_b"; break; fi
  done
  cat "$1" >> "$_b"
  export SSL_CERT_FILE="$_b" REQUESTS_CA_BUNDLE="$_b" NODE_EXTRA_CA_CERTS="$1"
  if command -v keytool >/dev/null 2>&1; then
    _jh=$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java.home = //p')
    if [ -n "$_jh" ] && [ -f "$_jh/lib/security/cacerts" ]; then
      cp "$_jh/lib/security/cacerts" "$OLIVIADB_TEST_DIR/trust.jks"
      chmod u+w "$OLIVIADB_TEST_DIR/trust.jks"
    fi
    keytool -importcert -noprompt -alias oliviadb -file "$1" -keystore "$OLIVIADB_TEST_DIR/trust.jks" -storepass changeit >/dev/null
    export JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStore=$OLIVIADB_TEST_DIR/trust.jks -Djavax.net.ssl.trustStorePassword=changeit"
  fi
}

if [ -n "${OLIVIADB_SERVER_URL:-}" ]; then
  : "${OLIVIADB_API_KEY:?OLIVIADB_API_KEY must be set with OLIVIADB_SERVER_URL}"
  : "${OLIVIADB_ADMIN_KEY:=$OLIVIADB_API_KEY}"
  export OLIVIADB_SERVER_URL OLIVIADB_API_KEY OLIVIADB_ADMIN_KEY
# With OLIVIADB_REQUIRE_LIVE=1 the image is for the container tests and the server comes from the core.
elif [ -n "${OLIVIADB_IMAGE:-}" ] && [ "${OLIVIADB_REQUIRE_LIVE:-}" != 1 ]; then
  # The image serves what a server built from the core serves here (docs/docker.md of the
  # core): the schema tools/sdk.olv, the native protocol over TLS (OLIVIADB_NATIVE=1) and the
  # DL/I programs of tools/dli granted to the configured principal (OLIVIADB_DLI_STORE,
  # OLIVIADB_DLI_LIBRARY, OLIVIADB_DLI_PROGRAMS), under tenant acme and principal sdk-agent.
  OLIVIADB_TEST_DIR=$(mktemp -d)
  mkdir -p "$OLIVIADB_TEST_DIR/tls" "$OLIVIADB_TEST_DIR/in/dli"
  for _c in server wrong; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=localhost \
      -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE" \
      -keyout "$OLIVIADB_TEST_DIR/$_c.key" -out "$OLIVIADB_TEST_DIR/$_c.pem" 2>/dev/null
  done
  cp "$OLIVIADB_TEST_DIR/server.pem" "$OLIVIADB_TEST_DIR/server.key" "$OLIVIADB_TEST_DIR/tls/"
  cp tools/sdk.olv "$OLIVIADB_TEST_DIR/in/sdk.olv"
  cp tools/dli/* "$OLIVIADB_TEST_DIR/in/dli/"
  # The image's user reads them: world-readable files (the test's own, removed at exit).
  chmod -R a+rX "$OLIVIADB_TEST_DIR/tls" "$OLIVIADB_TEST_DIR/in"
  _port=$(oliviadb_free_port)
  _nport=$(oliviadb_free_port)
  # The application key has no admin profile in the image (docs/docker.md of the core): the
  # operator routes (subject export and erase) take a second key, given in OLIVIADB_ADMIN_KEY.
  export OLIVIADB_API_KEY=contract-client-key OLIVIADB_ADMIN_KEY=contract-admin-key
  OLIVIADB_TEST_CONTAINER=$(docker run -d -p "127.0.0.1:$_port:8443" -p "127.0.0.1:$_nport:7655" \
    -e OLIVIADB_API_KEY=contract-client-key -e OLIVIADB_ADMIN_KEY=contract-admin-key -e OLIVIADB_TENANT=acme -e OLIVIADB_PRINCIPAL=sdk-agent \
    -e OLIVIADB_DEMO_CUSTOMERS=10 -e OLIVIADB_DEMO_DAYS=2 \
    -e OLIVIADB_SCHEMA=in/sdk.olv -e OLIVIADB_NATIVE=1 \
    -e OLIVIADB_DLI_STORE=dli-store -e OLIVIADB_DLI_LIBRARY=in/dli -e OLIVIADB_DLI_PROGRAMS=LOADPSB,READPSB,READ2PSB \
    -v "$OLIVIADB_TEST_DIR/tls:/data/tls" -v "$OLIVIADB_TEST_DIR/in:/data/in:ro" "$OLIVIADB_IMAGE")
  export OLIVIADB_SERVER_URL="https://localhost:$_port"
  export OLIVIADB_NATIVE_ADDR="localhost:$_nport" OLIVIADB_NATIVE_TLS=1
  export OLIVIADB_DLI_TEST_SERVER="localhost:$_nport"
  export OLIVIADB_CA_FILE="$OLIVIADB_TEST_DIR/server.pem" OLIVIADB_WRONG_CA_FILE="$OLIVIADB_TEST_DIR/wrong.pem"
  export OLIVIADB_WRONG_KEY_FILE="$OLIVIADB_TEST_DIR/wrong.key"
  oliviadb_trust "$OLIVIADB_CA_FILE"
  trap '_rc=$?; docker rm -f "$OLIVIADB_TEST_CONTAINER" >/dev/null 2>&1; rm -rf "$OLIVIADB_TEST_DIR"; exit $_rc' EXIT
  oliviadb_wait "$OLIVIADB_SERVER_URL" --cacert "$OLIVIADB_CA_FILE" || { docker logs "$OLIVIADB_TEST_CONTAINER" >&2; exit 1; }
else
  OLIVIADB_CORE=${OLIVIADB_CORE:-../oliviadb}
  OLIVIADB_TARGET=${OLIVIADB_TARGET:-$OLIVIADB_CORE/target}
  cargo build -q --release --manifest-path "$OLIVIADB_CORE/Cargo.toml" --target-dir "$OLIVIADB_TARGET" -p oliviadb-server -p oliviadb-ops
  # The schema tools of the code-first tests (oliviadb schema check|plan, oliviadb codegen) and a server to start.
  export OLIVIADB_CLI="$OLIVIADB_TARGET/release/oliviadb" OLIVIADB_SERVER_BIN="$OLIVIADB_TARGET/release/oliviadb-server"
  OLIVIADB_TEST_DIR=$(mktemp -d)
  export OLIVIADB_TEST_DIR  # tools/spawn-server.py copies its configuration
  _port=$(oliviadb_free_port)
  _nport=$(oliviadb_free_port)
  # The schema of the native protocol's contract tests (tools/sdk.olv); HTTP and the native
  # protocol over TLS with a certificate made here (and another one that did not sign it).
  # (Sourced from the repository's root, as check.sh does.)
  cp tools/sdk.olv "$OLIVIADB_TEST_DIR/sdk.olv"
  # DL/I programs through the server (client mode of liboliviadb_dli): the library of
  # tools/dli, its PSBs granted to sdk-agent, over the native protocol's TLS.
  mkdir -p "$OLIVIADB_TEST_DIR/dli"
  cp tools/dli/* "$OLIVIADB_TEST_DIR/dli/"
  for _c in server wrong; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=localhost \
      -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE" \
      -keyout "$OLIVIADB_TEST_DIR/$_c.key" -out "$OLIVIADB_TEST_DIR/$_c.pem" 2>/dev/null
  done
  cat > "$OLIVIADB_TEST_DIR/config.json" <<JSON
{"listen": "127.0.0.1:$_port", "dir": "data", "schema": "sdk.olv", "native_listen": "127.0.0.1:$_nport",
 "dli": {"store": "dli-store", "library": "dli", "views": {}, "programs": {"grants": {"sdk-agent": ["LOADPSB", "READPSB", "READ2PSB"]}}},
 "tls": {"cert": "server.pem", "key": "server.key"},
 "api_keys": [
  {"sha256": "$(oliviadb_sha256 client-key)", "tenant": "acme", "principal": "sdk-agent", "profiles": ["read", "memory"]},
  {"sha256": "$(oliviadb_sha256 admin-key)", "tenant": "acme", "principal": "sdk-admin", "profiles": ["read", "memory", "admin"]},
  {"sha256": "$(oliviadb_sha256 proposer-key)", "tenant": "acme", "principal": "sdk-proposer", "profiles": ["read", "memory"]},
  {"sha256": "$(oliviadb_sha256 approver-key)", "tenant": "acme", "principal": "sdk-approver", "profiles": ["read", "memory"]}
 ]}
JSON
  (cd "$OLIVIADB_TEST_DIR" && exec "$OLIVIADB_TARGET/release/oliviadb-server" --config config.json 2>server.log) &
  OLIVIADB_TEST_PID=$!
  trap '_rc=$?; kill $OLIVIADB_TEST_PID 2>/dev/null || true; wait $OLIVIADB_TEST_PID 2>/dev/null || true; rm -rf "$OLIVIADB_TEST_DIR"; exit $_rc' EXIT
  export OLIVIADB_SERVER_URL="https://localhost:$_port" OLIVIADB_API_KEY=client-key OLIVIADB_ADMIN_KEY=admin-key OLIVIADB_PROPOSER_KEY=proposer-key OLIVIADB_APPROVER_KEY=approver-key
  export OLIVIADB_NATIVE_ADDR="localhost:$_nport" OLIVIADB_NATIVE_TLS=1
  export OLIVIADB_DLI_TEST_SERVER="localhost:$_nport"
  export OLIVIADB_CA_FILE="$OLIVIADB_TEST_DIR/server.pem" OLIVIADB_WRONG_CA_FILE="$OLIVIADB_TEST_DIR/wrong.pem"
  # The wrong certificate's key: the ALPN test serves TLS with it in process.
  export OLIVIADB_WRONG_KEY_FILE="$OLIVIADB_TEST_DIR/wrong.key"
  # The HTTP clients trust the certificate (the JVM's trust store, Node's and OpenSSL's variables).
  oliviadb_trust "$OLIVIADB_CA_FILE"
  oliviadb_wait "$OLIVIADB_SERVER_URL" --cacert "$OLIVIADB_CA_FILE" || { cat "$OLIVIADB_TEST_DIR/server.log" >&2; exit 1; }
fi
echo "test-server: $OLIVIADB_SERVER_URL" >&2
