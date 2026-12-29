# SPDX-License-Identifier: Apache-2.0
"""An OliviaDB server in a Docker container for tests, with the standard library and the ``docker``
command only (no dependency is added to the client).

    from oliviadb.testing import OliviaDbContainer

    with OliviaDbContainer("ghcr.io/oliviadb/oliviadb:0.7.1", schema="ledger.olv") as db:
        db.add_key("teller")
        db.add_key("support", attrs={"branch": "B1"})
        http = db.http("teller")             # OliviaDbClient
        native = db.connect("teller")        # NativeClient
        db.restart_with("ledger-v2.olv")     # same ports, keys and data
        db.cli("schema", "check", "/data/schema.olv")

Keys are given before ``start()`` (the ``with`` block starts the container on the first use of a
key: call ``add_key`` before ``db.start()`` or use ``keys=``). The server runs the image's
``oliviadb-server`` with a certificate made at the first start (trusted by the clients this module
returns), the network API and the native protocol on ports that stay the same across a restart.

Host ports and the Docker name: ``ports=(http, native)`` publishes the two ports on those host ports,
``port_range=(from, to)`` picks both at random from ``from`` to ``to`` (both bounds included,
instead of 20000-29999), and
``name="ledger-it-1"`` is ``docker create --name``, for a CI that assigns ports or names.

No Docker: ``OliviaDbServer`` runs the ``oliviadb-server`` binary as a process in its ephemeral mode (below).

pytest: ``oliviadb.pytest_plugin`` (registered with pytest when the package is installed) gives the
session fixtures ``oliviadb_container`` (an ``OliviaDbContainer`` of the image in ``OLIVIADB_IMAGE``;
the test is skipped without it) and ``oliviadb_server`` (an ``OliviaDbServer``, no Docker; skipped when
the binary is missing). Override ``oliviadb_container_options`` or ``oliviadb_server_options`` (session
fixtures returning a dict of constructor arguments) to give a schema, ``name`` or ``port_range`` (and, for the
container, ``keys``; ``OliviaDbServer`` has one key, ``principal=`` and ``profiles=`` set it)::

    @pytest.fixture(scope="session")
    def oliviadb_container_options():
        return {"schema": "ledger.olv", "keys": {"teller": {}}}

The async clients: ``await db.connect_async(...)`` is the asyncio native client of ``connect``.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import re
import secrets
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.request
import warnings
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any

from . import OliviaDbClient, OliviaDbError, _send_batch
from .native import NativeClient
from .native_async import AsyncNativeClient

HTTP_PORT = 8443
NATIVE_PORT = 7655

JWT_ISSUER = "oliviadb-test"
JWT_AUDIENCE = "oliviadb-test"
JWT_TENANT_CLAIM = "oliviadb_tenant"
JWT_KID = "test-1"
BATCH_SIZE = 16

_START = (
    "set -e; umask 077; if [ ! -s /data/tls/server.pem ]; then mkdir -p /data/tls; "
    "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 -subj /CN=localhost "
    "-addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' -addext 'basicConstraints=critical,CA:FALSE' "
    "-keyout /data/tls/server.key -out /data/tls/server.pem 2>/dev/null; fi; "
    # The key of the test JWT issuer (fresh_tenant) and its JWKS: the public point is the last 64
    # bytes of the SPKI encoding of a P-256 key.
    "if [ ! -s /data/jwks.json ]; then "
    "openssl ecparam -name prime256v1 -genkey -noout -out /data/jwt.pem 2>/dev/null; "
    "openssl ec -in /data/jwt.pem -pubout -outform DER 2>/dev/null | tail -c 64 > /tmp/xy; "
    "x=$(head -c 32 /tmp/xy | openssl base64 -A | tr '+/' '-_' | tr -d =); "
    "y=$(tail -c 32 /tmp/xy | openssl base64 -A | tr '+/' '-_' | tr -d =); "
    'printf \'{"keys":[{"kty":"EC","crv":"P-256","alg":"ES256","use":"sig",'
    '"kid":"test-1","x":"%s","y":"%s"}]}\' "$x" "$y" > /data/jwks.json; fi; '
    "exec oliviadb-server --config /data/config.json"
)


def _docker(*args: str, check: bool = True, input: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    docker = shutil.which("docker")
    if docker is None:
        raise RuntimeError("OliviaDbContainer needs the docker command")
    r = subprocess.run([docker, *args], capture_output=True, input=input, check=False)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args[:2])}: {r.stderr.decode(errors='replace').strip()}")
    return r


def _b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _der_to_p1363(der: bytes) -> bytes:
    """An ECDSA signature as DER (SEQUENCE of two INTEGERs, what ``openssl dgst -sign`` writes)
    in the fixed 64-byte r || s form a JWT carries (RFC 7518 section 3.4)."""

    def length(at: int) -> tuple[int, int]:
        n = der[at]
        if n < 0x80:
            return n, at + 1
        k = n & 0x7F
        return int.from_bytes(der[at + 1 : at + 1 + k], "big"), at + 1 + k

    if not der or der[0] != 0x30:
        raise ValueError("not a DER ECDSA signature")
    _, at = length(1)
    parts = []
    for _ in range(2):
        if der[at] != 0x02:
            raise ValueError("not a DER ECDSA signature")
        n, at = length(at + 1)
        parts.append(int.from_bytes(der[at : at + n], "big").to_bytes(32, "big"))
        at += n
    return b"".join(parts)


def ndjson_operations(text: str) -> list[tuple[int, dict[str, Any]]]:
    """The operations of an NDJSON fixture with their line numbers: one JSON object per line;
    blank lines and lines that start with ``#`` are skipped."""
    ops: list[tuple[int, dict[str, Any]]] = []
    for number, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            op = json.loads(line)
        except json.JSONDecodeError as e:
            raise ValueError(f"fixture line {number}: {e.msg}") from e
        if not isinstance(op, dict):
            raise ValueError(f"fixture line {number}: an operation must be a JSON object")
        ops.append((number, op))
    return ops


def load_ndjson(client: OliviaDbClient, fixture: str | os.PathLike[str], *, batch_size: int = BATCH_SIZE) -> int:
    """Seeds an NDJSON fixture (a path, or the text itself when it holds a newline or starts with
    ``{``) through ``POST /v1/txn``, one atomic transaction per run of at most ``batch_size``
    operations (the default is the server's default ``txn scope cross`` bound, so the data passes the
    schema's checks and the profile's grants as production writes do). Under ``txn scope aggregate``
    a transaction may write one aggregate record only: a batch of several roots is refused (403,
    nothing applied) and is then sent as one transaction for each run of the same root. A refused
    transaction applies none of its operations and raises ``RuntimeError`` naming its first line.
    Returns the number of operations applied."""
    if batch_size < 1:
        raise ValueError(f"batch_size must be at least 1, got {batch_size}")
    text = str(fixture)
    if not ("\n" in text or text.lstrip().startswith("{")):
        text = Path(fixture).read_text(encoding="utf-8")
    ops = ndjson_operations(text)
    # The default `txn scope aggregate` refuses a transaction that writes two aggregate records
    # (403, nothing applied): a batch of several roots is then sent as one transaction for each
    # run of the same root, and later batches are cut that way at once (issue 269).
    paths = [str(op.get("path", "")) for _, op in ops]
    by_root = [False]

    def send(a: int, b: int) -> None:
        client.request("POST", "/v1/txn", {"ops": [op for _, op in ops[a:b]]})

    for i in range(0, len(ops), batch_size):
        for s, _, _, err in _send_batch(paths, i, min(i + batch_size, len(ops)), send, by_root, True):
            if isinstance(err, OliviaDbError):
                raise RuntimeError(f"fixture lines from {ops[s][0]}: {err}") from err
            if err is not None:
                raise err
    return len(ops)


def _free_port(low: int = 20000, high: int = 30000, *, other: int = 0) -> int:
    """A port of ``[low, high)``, by default below the system's ephemeral range, free on 127.0.0.1 (as
    tools/free_port.py chooses), and not ``other``."""
    for _ in range(200):
        p = random.randint(low, high - 1)
        if p == other:
            continue
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                continue
            return p
    raise RuntimeError(f"no free port in {low}-{high - 1}")


class OliviaDbContainer:
    """An OliviaDB server running in a Docker container for integration tests.

    Add at least one API key with :meth:`add_key` (or ``keys=``) before calling :meth:`start` or
    entering a ``with`` block. Exposes :meth:`http`, :meth:`connect`, :meth:`connect_async`,
    :meth:`fresh_tenant`, :meth:`restart_with`, and :meth:`cli`.
    """

    def __init__(
        self,
        image: str,
        *,
        schema: str | os.PathLike[str] | None = None,
        tenant: str = "test",
        keys: Mapping[str, Mapping[str, str]] | None = None,
        startup_timeout: float = 120.0,
        ephemeral: bool = False,
        ports: tuple[int, int] | None = None,
        port_range: tuple[int, int] | None = None,
        name: str | None = None,
    ) -> None:
        """``ephemeral=True``: the server runs in its ephemeral mode, for faster tests. Its store is a
        temporary directory inside the container, not synced to disk and thrown away when the server
        ends. It needs OliviaDB 0.6.0 or newer (``start`` fails with the server's log otherwise). Data
        does not survive a restart, so ``restart_with`` is refused: use a normal container for tests
        of a schema's evolution.

        ``ports=(http, native)``: the host ports (on 127.0.0.1) of the HTTP and the native port;
        ``port_range=(low, high)``: pick both at random from ``low`` to ``high`` (both bounds
        included, matching ``OliviaDbServer``); both default to free ports of 20000-29999.
        ``name``: the Docker container's name (``docker create --name``).
        A port or name that is taken fails ``start`` as Docker says."""
        self.image = image
        self.ephemeral = ephemeral
        self.tenant = tenant
        self.startup_timeout = startup_timeout
        self._schema = Path(schema) if schema is not None else None
        self._keys: list[dict[str, Any]] = []
        given = list(ports or ()) + (list(port_range) if port_range else [])
        for p in given:
            if not 1 <= p <= 65535:
                raise ValueError(f"not a port: {p}")
        if ports is not None and port_range is not None:
            raise ValueError("give ports or port_range, not both")
        if ports is not None and ports[0] == ports[1]:
            raise ValueError(f"the HTTP and the native port must differ: {ports[0]}")
        if port_range is not None and port_range[1] - port_range[0] < 1:
            raise ValueError(f"port_range {port_range} (both bounds included): a range of two ports at least is needed")
        if name is not None and not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", name):
            raise ValueError(f"a container name is letters, digits, _ . - and starts with a letter or digit: {name!r}")
        self.name = name
        if ports is not None:
            self._http_port, self._native_port = ports
        else:
            low, high = port_range or (20000, 29999)
            self._http_port = _free_port(low, high + 1)
            self._native_port = _free_port(low, high + 1, other=self._http_port)
        self._id: str | None = None
        self._dir: str | None = None
        self._jwt_attr_claims: list[str] = []
        self._fresh = 0
        for principal, attrs in (keys or {}).items():
            self.add_key(principal, attrs=attrs)

    # configuration -------------------------------------------------------------------

    def add_key(
        self,
        principal: str,
        *,
        attrs: Mapping[str, str] | None = None,
        tenant: str | None = None,
        scopes: Sequence[str] = ("read", "write"),
        profiles: Sequence[str] | None = None,
    ) -> str:
        """A random key for a principal (of the container's tenant unless ``tenant`` says another);
        returns it. Keys are part of the configuration: give them before ``start()``. ``scopes`` are the
        key's scopes (``read``, ``write``, ``admin``; the configuration member ``scopes`` of 0.6);
        ``profiles`` is the deprecated name of the same argument (0.5 and older servers)."""
        if self._id is not None:
            raise RuntimeError("add_key: the container is started; keys are configuration")
        if profiles is not None:
            warnings.warn("add_key(profiles=) is deprecated: use scopes=", DeprecationWarning, stacklevel=2)
        t = tenant or self.tenant
        if any(k["tenant"] == t and k["principal"] == principal for k in self._keys):
            raise ValueError(f"key for {t}/{principal} given twice")
        secret = "olv-test-" + secrets.token_hex(18)
        self.jwt_attr_claims(*(attrs or {}))
        self._keys.append(
            {
                "tenant": t,
                "principal": principal,
                "attrs": dict(attrs or {}),
                "scopes": list(profiles if profiles is not None else scopes),
                "secret": secret,
            }
        )
        return secret

    def jwt_attr_claims(self, *names: str) -> None:
        """Attribute names the test JWT issuer forwards to the server's row predicates for
        ``fresh_tenant`` sessions (the attributes of ``add_key`` are included)."""
        if self._id is not None:
            raise RuntimeError("jwt_attr_claims: the container is started; it is configuration")
        for n in names:
            if n not in self._jwt_attr_claims:
                self._jwt_attr_claims.append(n)

    def key(self, principal: str) -> str:
        """Return the generated API key secret for ``principal``. Raises ``KeyError`` if unknown."""
        for k in self._keys:
            if k["principal"] == principal:
                return str(k["secret"])
        raise KeyError(f"no key for principal {principal}")

    def _config(self) -> bytes:
        cfg: dict[str, Any] = {
            "listen": f"0.0.0.0:{HTTP_PORT}",
            "dir": ":memory:" if self.ephemeral else "store",
            **({"ephemeral": True} if self.ephemeral else {}),
            "native_listen": f"0.0.0.0:{NATIVE_PORT}",
            "tls": {"cert": "tls/server.pem", "key": "tls/server.key"},
            "jwt": {
                "issuer": JWT_ISSUER,
                "audience": JWT_AUDIENCE,
                "jwks_file": "jwks.json",
                "tenant_claim": JWT_TENANT_CLAIM,
                "attr_claims": {a: a for a in self._jwt_attr_claims},
            },
            "api_keys": [
                {
                    "sha256": hashlib.sha256(k["secret"].encode()).hexdigest(),
                    "tenant": k["tenant"],
                    "principal": k["principal"],
                    "scopes": k["scopes"],
                    "attrs": k["attrs"],
                }
                for k in self._keys
            ],
        }
        if self._schema is not None:
            cfg["schema"] = "schema.olv"
        return json.dumps(cfg).encode()

    def _put(self, files: Mapping[str, bytes]) -> None:
        """Copy files into /data of the (created or stopped) container, world-readable."""
        assert self._id is not None
        with tempfile.TemporaryDirectory() as d:
            for name, data in files.items():
                p = Path(d, name)
                p.write_bytes(data)
                p.chmod(0o644)
            Path(d).chmod(0o755)
            _docker("cp", f"{d}/.", f"{self._id}:/data")

    # lifecycle -----------------------------------------------------------------------

    def _create_args(self) -> list[str]:
        """The arguments of ``docker create``."""
        return [
            "create",
            "--entrypoint",
            "/usr/bin/tini",
            "--no-healthcheck",
            *(["--name", self.name] if self.name is not None else []),
            "-p",
            f"127.0.0.1:{self._http_port}:{HTTP_PORT}",
            "-p",
            f"127.0.0.1:{self._native_port}:{NATIVE_PORT}",
            self.image,
            "--",
            "sh",
            "-c",
            _START,
        ]

    def start(self) -> OliviaDbContainer:
        """Create and start the container, wait until ``/readyz`` responds 200, and copy out the
        generated TLS certificate. Raises ``RuntimeError`` if no keys were added or startup fails."""
        if not self._keys:
            raise RuntimeError("OliviaDbContainer: give at least one key with add_key")
        r = _docker(*self._create_args())
        self._id = r.stdout.decode().strip()
        try:
            self._put(self._files())
            _docker("start", self._id)
            self._wait()
            if self.ephemeral and "EPHEMERAL mode" not in self.logs():
                raise RuntimeError(
                    "OliviaDbContainer(ephemeral=True): the server did not start in its ephemeral mode "
                    f"(it needs OliviaDB 0.6.0 or newer):\n{self.logs()}"
                )
            self._dir = tempfile.mkdtemp(prefix="oliviadb-test-")
            _docker("cp", f"{self._id}:/data/tls/server.pem", self.ca_file)
        except BaseException:
            self.stop()
            raise
        return self

    def _files(self) -> dict[str, bytes]:
        files = {"config.json": self._config()}
        if self._schema is not None:
            files["schema.olv"] = self._schema.read_bytes()
        return files

    def _ready(self) -> bool:
        """GET /readyz on the mapped port, from the host: the core image holds no curl, so nothing is run in
        the container. The certificate is made at the first start and fetched after it, so it is not checked
        here (only readiness is asked); the clients this class returns do trust it."""
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            with urllib.request.urlopen(f"https://127.0.0.1:{self._http_port}/readyz", timeout=2, context=ctx) as r:
                return bool(r.status == 200)
        except (OSError, ValueError):
            return False

    def _wait(self) -> None:
        assert self._id is not None
        deadline = time.monotonic() + self.startup_timeout
        while time.monotonic() < deadline:
            if self._ready():
                return
            state = _docker("inspect", "-f", "{{.State.Running}}", self._id, check=False).stdout.strip()
            if state != b"true":
                raise RuntimeError(f"OliviaDB exited at start:\n{self.logs()}")
            time.sleep(0.2)
        raise RuntimeError(f"OliviaDB not ready after {self.startup_timeout}s:\n{self.logs()}")

    def restart_with(self, schema: str | os.PathLike[str] | None = None) -> OliviaDbContainer:
        """Stop the server, replace the schema (``None``: read the same file again) and start it on
        the same data directory, ports and keys; returns when it is ready."""
        if self.ephemeral:
            raise RuntimeError(
                "restart_with: an ephemeral container forgets its data at a restart; "
                "use a container without ephemeral=True to test a schema's evolution"
            )
        if schema is not None:
            self._schema = Path(schema)
        if self._id is None:
            raise RuntimeError("restart_with: the container is not started")
        _docker("stop", "-t", "10", self._id)
        self._put(self._files())
        _docker("start", self._id)
        try:
            self._wait()
        except RuntimeError as e:
            raise RuntimeError(f"OliviaDB did not come up after the restart: {e}") from e
        return self

    def stop(self) -> None:
        """Remove the container, its anonymous volumes, and the temporary certificate directory.
        Safe to call more than once."""
        if self._id is not None:
            _docker("rm", "-f", "-v", self._id, check=False)
            self._id = None
        if self._dir is not None:
            shutil.rmtree(self._dir, ignore_errors=True)
            self._dir = None

    def __enter__(self) -> OliviaDbContainer:
        return self.start() if self._id is None else self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.stop()

    # access --------------------------------------------------------------------------

    @property
    def ca_file(self) -> str:
        """The server's certificate (PEM), the trust anchor of ``http()`` and ``connect()``."""
        if self._dir is None:
            raise RuntimeError("the container is not started")
        return str(Path(self._dir, "ca.pem"))

    @property
    def http_url(self) -> str:
        """Base HTTPS URL of the container's network API (``https://localhost:<port>``)."""
        return f"https://localhost:{self._http_port}"

    @property
    def native_port(self) -> int:
        """Host TCP port mapped to the container's native TLS listener."""
        return self._native_port

    def http(self, principal: str, **options: Any) -> OliviaDbClient:
        """Create an :class:`OliviaDbClient` authenticated as ``principal`` and trusting the
        container's TLS certificate."""
        return OliviaDbClient(self.http_url, api_key=self.key(principal), ca_file=self.ca_file, **options)

    def connect(self, principal: str) -> NativeClient:
        """Open a TLS :class:`NativeClient` authenticated as ``principal``."""
        return NativeClient.connect_tls(
            "localhost", self._native_port, "token", self.key(principal), ca_file=self.ca_file
        )

    async def connect_async(self, principal: str) -> AsyncNativeClient:
        """The asyncio native client of ``connect`` (await it inside the running loop; wrap it in
        ``AsyncDb.native(...)`` for typed requests). ``await client.aclose()`` ends it."""
        return await AsyncNativeClient.connect_tls(
            "localhost", self._native_port, "token", self.key(principal), ca_file=self.ca_file
        )

    def load_ndjson(self, principal: str, fixture: str | os.PathLike[str], *, batch_size: int = BATCH_SIZE) -> int:
        """Seeds an NDJSON fixture as ``principal`` (see ``load_ndjson``); returns the operations applied."""
        with self.http(principal) as http:
            return load_ndjson(http, fixture, batch_size=batch_size)

    def fresh_tenant(
        self,
        principal: str,
        *,
        attrs: Mapping[str, str] | None = None,
        profiles: Sequence[str] = ("read", "memory"),
    ) -> TenantSession:
        """A session of a brand-new tenant (``test-1``, ``test-2``, ...) for one test, without a new
        key in the configuration or a restart: a bearer JWT signed by the container's own test key
        (the server trusts it through its ``jwt`` configuration). Attribute names beyond those of
        ``add_key`` must be declared with ``jwt_attr_claims`` before ``start()``."""
        self._fresh += 1
        return self.tenant_session(f"test-{self._fresh}", principal, attrs=attrs, profiles=profiles)

    def tenant_session(
        self,
        tenant: str,
        principal: str,
        *,
        attrs: Mapping[str, str] | None = None,
        profiles: Sequence[str] = ("read", "memory"),
    ) -> TenantSession:
        """A session of a named tenant (a bearer JWT; see ``fresh_tenant``)."""
        return TenantSession(self, tenant, principal, self._mint(tenant, principal, dict(attrs or {}), list(profiles)))

    def _mint(self, tenant: str, principal: str, attrs: dict[str, str], profiles: list[str]) -> str:
        if self._id is None:
            raise RuntimeError("the container is not started")
        now = int(time.time())
        claims: dict[str, Any] = {
            "iss": JWT_ISSUER,
            "aud": JWT_AUDIENCE,
            "sub": principal,
            JWT_TENANT_CLAIM: tenant,
            "iat": now,
            "exp": now + 3600,
            "scope": " ".join(p if p.startswith("oliviadb.") else f"oliviadb.{p}" for p in profiles),
        }
        for k, v in attrs.items():
            claims.setdefault(k, v)
        header = {"alg": "ES256", "typ": "JWT", "kid": JWT_KID}
        signing = (
            _b64u(json.dumps(header, separators=(",", ":")).encode())
            + "."
            + _b64u(json.dumps(claims, separators=(",", ":")).encode())
        )
        r = _docker(
            "exec", "-i", self._id, "openssl", "dgst", "-sha256", "-sign", "/data/jwt.pem", input=signing.encode()
        )
        return signing + "." + _b64u(_der_to_p1363(r.stdout))

    def cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        """Run ``oliviadb ARGS...`` in the container (the result has returncode, stdout, stderr)."""
        if self._id is None:
            raise RuntimeError("cli: the container is not started")
        r = _docker("exec", self._id, "oliviadb", *args, check=False)
        return subprocess.CompletedProcess(
            r.args, r.returncode, r.stdout.decode(errors="replace"), r.stderr.decode(errors="replace")
        )

    def logs(self) -> str:
        """Return the last 50 lines of container stdout and stderr, or ``""`` when not started."""
        if self._id is None:
            return ""
        r = _docker("logs", "--tail", "50", self._id, check=False)
        return (r.stdout + r.stderr).decode(errors="replace")


class TenantSession:
    """A tenant of its own, authenticated by a bearer JWT of the container's test issuer."""

    def __init__(self, container: OliviaDbContainer, tenant: str, principal: str, token: str) -> None:
        self.container = container
        self.tenant = tenant
        self.principal = principal
        self.token = token

    def http(self, **options: Any) -> OliviaDbClient:
        """Create an :class:`OliviaDbClient` authenticated with this tenant session's bearer JWT."""
        return OliviaDbClient(self.container.http_url, token=self.token, ca_file=self.container.ca_file, **options)

    def connect(self) -> NativeClient:
        """Open a TLS :class:`NativeClient` authenticated with this tenant session's bearer JWT."""
        return NativeClient.connect_tls(
            "localhost", self.container.native_port, "bearer", self.token, ca_file=self.container.ca_file
        )

    async def connect_async(self) -> AsyncNativeClient:
        """The asyncio native client of ``connect``."""
        return await AsyncNativeClient.connect_tls(
            "localhost", self.container.native_port, "bearer", self.token, ca_file=self.container.ca_file
        )

    def load_ndjson(self, fixture: str | os.PathLike[str], *, batch_size: int = BATCH_SIZE) -> int:
        """Seeds an NDJSON fixture into this tenant (see ``load_ndjson``)."""
        with self.http() as http:
            return load_ndjson(http, fixture, batch_size=batch_size)


class OliviaDbServer:
    """An ``oliviadb-server`` process in its ephemeral mode, for tests on a machine without Docker or where
    the Docker daemon is the slow part (OliviaDB/oliviadb#119): the store is a temporary directory (nothing
    is synced), the server is ready in a fraction of a second, and ``stop()`` (or leaving the ``with``
    block) stops it and removes the directory. It has the connection side of ``OliviaDbContainer``
    (``http()``, ``connect()``, ``ca_file``, ``http_url``, ``native_port``, ``key``) for one tenant
    (``test``) and one principal (``principal=``, default ``tester``; for a typed schema, the service name its
    profile is written for). ``port_range=(from, to)`` picks both ports at random from ``from`` to ``to``, both
    included (a range of two ports is enough; the container's range is ``[from, to)``). The binary is the
    ``binary=`` file or the environment variable ``OLIVIADB_SERVER_BIN``; ``openssl`` on the path makes the
    test certificate. ``scopes=`` are the key's scopes (default ``read``, ``write``); ``ready_timeout=`` (seconds,
    default 20) is how long ``start()`` waits for the ports.

    >>> # Start an ephemeral local server process for integration tests:
    >>> srv = OliviaDbServer(port_range=(21100, 21200))
    >>> isinstance(srv, OliviaDbServer)
    True
    """

    def __init__(
        self,
        binary: str | os.PathLike[str] | None = None,
        *,
        schema: str | os.PathLike[str] | None = None,
        name: str = "oliviadb-test",
        port_range: tuple[int, int] = (20000, 29999),
        principal: str = "tester",
        scopes: Sequence[str] = ("read", "write"),
        profiles: Sequence[str] | None = None,
        ready_timeout: float = 20.0,
    ) -> None:
        low, high = port_range
        if not 1 <= low < high <= 65535:
            raise ValueError(f"port_range {port_range} (both bounds included): need 1 <= from < to <= 65535")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
            raise ValueError(f"name {name!r}: letters, digits, '_', '.' and '-' only")
        bin_ = binary if binary is not None else os.environ.get("OLIVIADB_SERVER_BIN", "")
        if not str(bin_):
            raise RuntimeError("OliviaDbServer: give the oliviadb-server file with binary= or OLIVIADB_SERVER_BIN")
        # The server starts in its own temporary directory: a path that is relative to this process's
        # working directory is made absolute here (a bare name is looked up on PATH, as before).
        has_dir = os.sep in str(bin_) or (os.altsep is not None and os.altsep in str(bin_))
        self._binary = os.path.abspath(bin_) if has_dir else str(bin_)
        self._schema = schema
        self._name = name
        self._range = port_range
        self._principal = principal
        if profiles is not None:
            warnings.warn("OliviaDbServer(profiles=) is deprecated: use scopes=", DeprecationWarning, stacklevel=2)
        self._scopes = list(profiles if profiles is not None else scopes)
        self._ready_timeout = ready_timeout
        self._dir: str | None = None
        self._proc: subprocess.Popen[bytes] | None = None
        self._http_port = 0
        self._native_port = 0
        self._key = "olv-test-" + secrets.token_hex(18)

    def _config(self) -> bytes:
        cfg: dict[str, Any] = {
            "listen": f"127.0.0.1:{self._http_port}",
            "dir": ":memory:",
            "ephemeral": True,
            "native_listen": f"127.0.0.1:{self._native_port}",
            "tls": {"cert": "server.pem", "key": "server.key"},
        }
        if self._schema is not None:
            cfg["schema"] = "schema.olv"
        cfg["api_keys"] = [
            {
                "sha256": hashlib.sha256(self._key.encode()).hexdigest(),
                "tenant": "test",
                "principal": self._principal,
                "scopes": self._scopes,
                "attrs": {},
            }
        ]
        return json.dumps(cfg).encode()

    def start(self) -> OliviaDbServer:
        """Generate a self-signed TLS certificate, start the ephemeral server subprocess, and wait
        until both HTTP and native ports accept connections. Raises ``RuntimeError`` on failure."""
        if self._proc is not None:
            return self
        low, high = self._range
        # A port can be taken between its choice here and the server's bind: then other ports, three
        # times in all. A range of two ports leaves no other choice.
        for attempt in range(1, 4):
            try:
                self._launch()
                return self
            except RuntimeError as e:
                self.stop()
                if "Address already in use" not in str(e):
                    raise
                if high - low == 1:
                    raise RuntimeError(
                        f"OliviaDbServer: a port of the range {low}-{high} you gave is in use: {e}"
                    ) from e
                if attempt == 3:
                    raise
            except BaseException:
                self.stop()
                raise
        raise AssertionError("unreachable")

    def _launch(self) -> None:
        try:
            self._dir = tempfile.mkdtemp(prefix=self._name + "-")
            # _free_port takes a half-open range; this one includes its upper bound (#571)
            self._http_port = _free_port(self._range[0], self._range[1] + 1)
            self._native_port = _free_port(self._range[0], self._range[1] + 1, other=self._http_port)
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:P-256",
                    "-nodes",
                    "-days",
                    "2",
                    "-subj",
                    "/CN=localhost",
                    "-addext",
                    "subjectAltName=DNS:localhost,IP:127.0.0.1",
                    "-addext",
                    "basicConstraints=critical,CA:FALSE",
                    "-keyout",
                    "server.key",
                    "-out",
                    "server.pem",
                ],
                cwd=self._dir,
                check=True,
                capture_output=True,
                timeout=30,
            )
            if self._schema is not None:
                shutil.copyfile(self._schema, Path(self._dir, "schema.olv"))
            Path(self._dir, "config.json").write_bytes(self._config())
            with open(Path(self._dir, "server.log"), "wb") as log:
                self._proc = subprocess.Popen(
                    [self._binary, "--config", "config.json"], cwd=self._dir, stdout=log, stderr=subprocess.STDOUT
                )
            self._wait()
        except BaseException:
            self.stop()
            raise

    def _log(self) -> str:
        try:
            return Path(self._dir or "", "server.log").read_text(errors="replace")
        except OSError:
            return "(no log)"

    @staticmethod
    def _open(port: int) -> bool:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return True
        except OSError:
            return False

    def _wait(self) -> None:
        assert self._proc is not None
        end = time.monotonic() + self._ready_timeout
        while time.monotonic() < end:
            if self._proc.poll() is not None:
                raise RuntimeError(f"OliviaDbServer: the server ended with {self._proc.returncode}:\n{self._log()}")
            # The server's own line too: an open port may be another process's, ours not yet ended.
            listening = f"listening on 127.0.0.1:{self._http_port} " in self._log()
            if listening and self._open(self._http_port) and self._open(self._native_port):
                if "EPHEMERAL mode" not in self._log():
                    raise RuntimeError(
                        "OliviaDbServer: the server did not start in its ephemeral mode "
                        f"(it needs OliviaDB 0.6.0 or newer):\n{self._log()}"
                    )
                return
            time.sleep(0.02)
        raise RuntimeError(f"OliviaDbServer: not listening after {self._ready_timeout:g} s:\n{self._log()}")

    def stop(self) -> None:
        """Stops the server and removes its directory; safe to call twice."""
        proc, self._proc = self._proc, None
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(5)
        if self._dir is not None:
            shutil.rmtree(self._dir, ignore_errors=True)
            self._dir = None

    def __enter__(self) -> OliviaDbServer:
        return self.start()

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.stop()

    @property
    def key(self) -> str:
        """The API key of the principal."""
        return self._key

    @property
    def ca_file(self) -> str:
        """The server's certificate (PEM), the trust anchor of ``http()`` and ``connect()``."""
        if self._dir is None:
            raise RuntimeError("the server is not started")
        return str(Path(self._dir, "server.pem"))

    @property
    def http_url(self) -> str:
        """Base HTTPS URL of the server's network API (``https://localhost:<port>``)."""
        return f"https://localhost:{self._http_port}"

    @property
    def native_port(self) -> int:
        """TCP port of the server's native TLS listener."""
        return self._native_port

    def http(self, **options: Any) -> OliviaDbClient:
        """Create an :class:`OliviaDbClient` connected to this server and trusting its certificate."""
        return OliviaDbClient(self.http_url, api_key=self._key, ca_file=self.ca_file, **options)

    def connect(self) -> NativeClient:
        """Open a TLS :class:`NativeClient` connected to this server."""
        return NativeClient.connect_tls("localhost", self._native_port, "token", self._key, ca_file=self.ca_file)

    async def connect_async(self) -> AsyncNativeClient:
        """The asyncio native client of ``connect`` (await it inside the running loop)."""
        return await AsyncNativeClient.connect_tls(
            "localhost", self._native_port, "token", self._key, ca_file=self.ca_file
        )
