# Contributing to OliviaDB for Python

## Build and test

```sh
./check.sh     # ruff (lint, format), mypy, the client's and every adapter's tests against a live server
```

Before a push and before a release the checks run with `OLIVIADB_REQUIRE_LIVE=1 OLIVIADB_IMAGE=<image of the core under test>`: a test that is skipped then makes the run red, unless `tools/allowed-skips.txt` names it with its reason.

The tests need an OliviaDB server: `tools/test-server.sh` starts one from a Docker image
(`OLIVIADB_IMAGE`), a core checkout (`OLIVIADB_CORE`), or uses yours
(`OLIVIADB_SERVER_URL` with `OLIVIADB_API_KEY` and `OLIVIADB_ADMIN_KEY`). Each adapter gets
its own virtual environment under `.venvs` (`OLIVIADB_VENVS`) with its pinned framework
versions; frameworks that need another Python are installed with
[`uv`](https://docs.astral.sh/uv/). The linters are pinned in `requirements-lint.txt`
(`.venvs/lint`); a kept environment is rebuilt when its adapter's pins change:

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

## Refreshing the pins

Every adapter has a `requirements-test.in` (the exact framework and test dependencies) and a
`requirements-test.txt` compiled from it with every hash. `adapters/run_tests.py` (so
`check.sh` and CI) installs the adapter's tests from that file with `--require-hashes` and
refuses an adapter without one. To move to a newer framework release, change the version in
`requirements-test.in` and the "built and tested against" line of the adapter's
`pyproject.toml`, run `python3 tools/refresh_pins.py <adapter>` (needs `uv`), then the
adapter's tests, and commit both files.

The nightly workflow `adapters-latest` runs each adapter on the newest releases its
`pyproject.toml` allows, unpinned (`OLIVIADB_LATEST=1 python3 adapters/run_tests.py <adapter>`).
It only reports: a red run means a framework release needs a look (a new pin, a fix in the
adapter, or a tighter range in `pyproject.toml`); it does not gate pull requests or releases.
