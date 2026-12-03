# Contributing to OliviaDB for Python

## Build and test

```sh
./check.sh     # ruff (lint, format), mypy, the client's and every adapter's tests against a live server
```

The tests need an OliviaDB server: `tools/test-server.sh` starts one from a Docker image
(`OLIVIADB_IMAGE`), a core checkout (`OLIVIADB_CORE`), or uses yours
(`OLIVIADB_SERVER_URL` with `OLIVIADB_API_KEY` and `OLIVIADB_ADMIN_KEY`). Each adapter gets
its own virtual environment under `.venvs` (`OLIVIADB_VENVS`) with its pinned framework
versions; frameworks that need another Python are installed with
[`uv`](https://docs.astral.sh/uv/). The linters are pinned in `requirements-lint.txt`
(`.venvs/lint`):

```sh
.venvs/lint/bin/ruff check . && .venvs/lint/bin/ruff format --check .
.venvs/lint/bin/mypy --strict oliviadb-client/src/oliviadb
```

CI adds the client's tests on every supported Python (3.10 to 3.14), typos, the workflow
linters and the sign-off check.

## What a change needs

* A test that fails before it and passes after it; tests wait for observable state, never
  for a fixed time.
* Expected behaviour from the network API's specification (`oliviadb-spec`,
  `oliviadb-api.openapi.json`), the live server, and the framework's own documentation and
  conformance suites, never from what the adapter printed.
* `CHANGELOG.md` updated under "Unreleased" for a user-visible change.
* Signed-off commits (`git commit -s`); pull request titles follow Conventional Commits.
  Contributions are under Apache-2.0 (`LICENSE`).

Report security issues as [`SECURITY.md`](SECURITY.md) says. Everyone taking part follows
the [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md).
