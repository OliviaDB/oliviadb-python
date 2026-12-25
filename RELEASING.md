<!-- SPDX-License-Identifier: Apache-2.0 -->
# Releasing OliviaDB for Python

A release is a tag `vX.Y.Z` on `main`, the same version as the core release it goes with.

It is tagged after the core release has published its GitHub Release (its native libraries come from there), without waiting for the core's images. The workflow first waits for the `ci` run of that commit on `main` (job `ci-green`) and publishes nothing if it did not succeed.

1. `./check.sh` green on `main` against the core release it goes with (`OLIVIADB_CORE`).
2. Set the version to X.Y.Z (`version` in `oliviadb-client/pyproject.toml`, `oliviadb-dli/pyproject.toml`, `oliviadb-embedded/pyproject.toml` (also the `oliviadb==` it depends on and the `oliviadb-embedded==` pin of the `embedded` extra in `oliviadb-client/pyproject.toml`) and each `adapters/*/pyproject.toml`) and move the `[Unreleased]` section of `CHANGELOG.md`
   to `[X.Y.Z] - YYYY-MM-DD`: the release notes are taken from it. Commit (`git commit -s`).
3. `git tag -s vX.Y.Z -m "OliviaDB for Python X.Y.Z"` and `git push origin vX.Y.Z`.
4. The core's release of the same version must exist first: the wheels of `oliviadb-dli`
   (Linux x86_64 and aarch64, macOS arm64 and x86_64) carry its `liboliviadb_dli`, which
   `tools/dli_wheels.py X.Y.Z dist` takes from that GitHub Release (checked against its
   `SHA256SUMS`); the release job stops unless there are four. The wheels of `oliviadb-embedded` carry its `liboliviadb_embedded_ffi` the same way (`tools/embedded_wheels.py X.Y.Z dist`).
5. The tag runs `.github/workflows/release.yml`: every sdist and wheel, `SHA256SUMS` and an SPDX SBOM on a GitHub Release; then on PyPI by trusted publishing (no token) when the repository variable `OLIVIADB_PYPI_PUBLISH` is `true`: each project of the `pypi` job's list whose `publish` is true, from its own environment.
6. Check the GitHub Release (archives, `SHA256SUMS`, SBOM) and the registry.

## PyPI

A new PyPI project needs a "pending publisher" (trusted publishing) registered by the owner
before the first tag that publishes it: on pypi.org, Your projects, Publishing, add a pending
publisher with owner `OliviaDB`, repository `oliviadb-python`, workflow `release.yml` and the
project's environment (the table below). The first job of `release.yml` (`publishers`,
`tools/pypi_publisher_check.sh`) asks PyPI for every project with `publish: true` before
anything is built: a missing publisher stops the release there. `tools/check_publish_list.py`
fails when a package directory is in neither the build list nor the matrix.

The same job checks one publisher ahead of a release: run the workflow by hand with the
project and `check_only`. A pending publisher creates its project at that first use (empty
until the release), which also frees one of the three pending slots.

PyPI ties a trusted publisher to the repository, the workflow and the environment, refuses a
second pending publisher with the same three, and holds at most three pending publishers at
once. So each project is published from its own environment, listed in the `pypi` job of
`.github/workflows/release.yml`:

| Project | Environment | Status |
|---|---|---|
| `oliviadb` (the client) | `pypi` | published on PyPI |
| `oliviadb-embedded` (the library of `oliviadb.embedded`) | `pypi-embedded` | published on PyPI (since 0.6.1) |
| `oliviadb-dli` (the DL/I binding) | `pypi-dli` | published on PyPI |
| `langchain-oliviadb` | `pypi-langchain` | published on PyPI (since 0.6.0) |
| `oliviadb-langgraph` | `pypi-langgraph` | published on PyPI |
| `oliviadb-llamaindex` | `pypi-llamaindex` | published on PyPI |
| `oliviadb-crewai` | `pypi-crewai` | published on PyPI |
| `oliviadb-agent-framework` | `pypi-agent-framework` | published on PyPI |
| `oliviadb-google-adk` | `pypi-google-adk` | published on PyPI |
| `oliviadb-openai-agents` | `pypi-openai-agents` | published on PyPI |
| `oliviadb-pydantic-ai` | `pypi-pydantic-ai` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-haystack` | `pypi-haystack` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-strands` | `pypi-strands` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-claude-agent-sdk` | `pypi-claude-agent-sdk` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-agno` | `pypi-agno` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-ag2` | `pypi-ag2` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-mem0` | `pypi-mem0` | GitHub Release only; on PyPI from 0.7.0 |
| `oliviadb-memori` | `pypi-memori` | GitHub Release only; on PyPI from 0.7.0 |

Since 0.7.0 every project is `publish: true`. The pending publishers of the eight new ones
(`pydantic-ai` to `memori`) are registered three at a time, each followed by a `check_only`
run. To publish one project of a release that is already out, run
`.github/workflows/release.yml` by hand (`workflow_dispatch`) on the release's tag (such as
`v0.7.0`) with `project` (the PyPI project name); `check_only: true` only asks PyPI whether the
trusted publisher accepts the workflow. A run on a branch is refused.

Before the release branch is pushed, run `python3 tools/check_carried_entries.py` (after `git fetch origin`):
it lists the entries of the section being released that are also under `Unreleased` of the newest
`next-*` branch. For each, either find its change in the release or remove the entry; confirmed
ones go into `tools/carried-entries-confirmed.txt`. `check.sh` runs it on a `release-*` branch.
