# SPDX-License-Identifier: Apache-2.0
"""The TLS context of the clients."""

from __future__ import annotations

import ssl


def client_context(ca_file: str | None = None) -> ssl.SSLContext:
    """A client context that verifies the server's certificate chain (the platform's roots, or
    ``ca_file``) and host name, and accepts TLS 1.2 and 1.3 only. ``create_default_context``
    alone takes its lowest version from the Python build and the OpenSSL configuration, which
    on older systems still allow TLS 1.0 and 1.1 (deprecated by RFC 8996); the floor is set
    here so that it does not depend on them."""
    try:
        ctx = ssl.create_default_context(cafile=ca_file)
    except OSError as e:
        if ca_file is None or isinstance(e, ssl.SSLError):
            raise
        raise type(e)(e.errno, f"ca_file: {e.strerror}", ca_file) from e
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx
