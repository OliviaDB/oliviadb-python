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
project's environment (the table below); create that environment on the repository. Without
it the project's job of the `pypi` matrix fails at the upload (the GitHub Release is still
made) and the package is not on PyPI. `tools/check_publish_list.py` fails when a package
directory is in neither the build list nor the matrix. `langchain-oliviadb` (environment
`pypi-langchain`) has `publish: true`: it was not built or published for 0.6.0, so its first upload is the next release, and its pending publisher must exist before that tag.

PyPI ties a trusted publisher to the repository, the workflow and the environment, refuses a
second pending publisher with the same three, and holds at most three pending publishers at
once. So each project is published from its own environment, listed in the `pypi` job of
`.github/workflows/release.yml`:

| Project | Environment | 0.1.0 | 0.1.1 | 0.1.2 | 0.1.3 |
|---|---|---|---|---|---|
| `oliviadb` (the client) | `pypi` | published | published | published | published |
| `oliviadb-agent-framework` | `pypi-agent-framework` | published | published | published | published |
| `oliviadb-dli` (the DL/I binding) | `pypi-dli` | published | published | published | published |
| `oliviadb-embedded` (the library of `oliviadb.embedded`) | `pypi-embedded` | - | - | - | its trusted publisher (environment `pypi-embedded`) must be registered on PyPI before the first tag that has it |
| `oliviadb-crewai` | `pypi-crewai` | GitHub Release only | published (pending publisher registered; the first upload creates the project) | published | published |
| `oliviadb-google-adk` | `pypi-google-adk` | GitHub Release only | GitHub Release only (PyPI's limit of three pending publishers; registered after 0.1.1) | GitHub Release only (its README says how to install the wheel) | GitHub Release only |
| `oliviadb-langgraph` | `pypi-langgraph` | GitHub Release only | published (pending publisher registered; the first upload creates the project) | published | published |
| `oliviadb-llamaindex` | `pypi-llamaindex` | GitHub Release only | published (pending publisher registered; the first upload creates the project) | published | published |
| `oliviadb-openai-agents` | `pypi-openai-agents` | GitHub Release only | GitHub Release only (PyPI's limit of three pending publishers; registered after 0.1.1) | GitHub Release only (its README says how to install the wheel) | GitHub Release only |

The first three have pending publishers (owner `OliviaDB`, repository `oliviadb-python`,
workflow `release.yml`, their environment): the first upload creates each project, so no
manual bootstrap is needed. Before the tag v0.1.0: create the environments `pypi`,
`pypi-agent-framework` and `pypi-dli` on the repository and set
`OLIVIADB_PYPI_PUBLISH=true`.

For each of the other five (the table's "GitHub Release only"), once the first projects exist (and so free pending
publisher slots): register its pending publisher with its environment, create the
environment on the repository, and set its `publish` to true in the job's list; the next
release publishes it.

All eight are now `publish: true`: the pending publishers of `oliviadb-google-adk` and
`oliviadb-openai-agents` were registered after 0.1.3 (environments `pypi-google-adk` and
`pypi-openai-agents`), so the next release's first upload creates both projects and their
READMEs say `pip install`.
