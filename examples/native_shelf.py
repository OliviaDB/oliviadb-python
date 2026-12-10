# SPDX-License-Identifier: Apache-2.0
"""Create, read and delete a record of the test server's Shelf aggregate."""

import os

from oliviadb.native import NativeClient


def main():
    host, port = os.environ["OLIVIADB_NATIVE_ADDR"].rsplit(":", 1)
    args = (host, int(port), "token", os.environ["OLIVIADB_API_KEY"])
    if os.environ.get("OLIVIADB_NATIVE_TLS") == "1":
        client = NativeClient.connect_tls(*args, ca_file=os.environ.get("OLIVIADB_CA_FILE"))
    else:
        client = NativeClient.connect_tcp(*args)
    with client:
        path = f"Shelf/ex{os.getpid()}"
        status, _ = client.write("POST", path, {"fields": {"label": "Workshop", "count": 2}})
        assert status == 201
        try:
            shelf = client.get(path).to_json(False)
            assert shelf["fields"] == {"label": "Workshop", "count": 2}
            print(shelf["path"])
        finally:
            client.write("DELETE", path, {})


if __name__ == "__main__":
    main()
