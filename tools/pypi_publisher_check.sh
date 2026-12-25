#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Is there a PyPI trusted publisher for this job (repository, workflow, environment)? Exchanges the
# job's OIDC token for a PyPI token and throws the token away (https://docs.pypi.org/trusted-publishers/using-a-publisher/).
# release.yml runs it for every project before anything is published, so that a missing publisher
# stops the release before the first upload and not in the middle of it. A pending publisher creates
# its project at this first use. Needs `permissions: id-token: write`.
set -eu
project=${1:?usage: tools/pypi_publisher_check.sh PROJECT}
fail() { echo "::error::$project: $1 (RELEASING.md, \"A new PyPI project\")"; exit 1; }
[ -n "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" ] || fail "no OIDC token in this job (id-token: write)"
id=$(curl -fsS -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN" "$ACTIONS_ID_TOKEN_REQUEST_URL&audience=pypi" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["value"])') || fail "GitHub gave no OIDC token"
answer=$(printf '{"token": "%s"}' "$id" | curl -sS -H "Content-Type: application/json" --data-binary @- https://pypi.org/_/oidc/mint-token) ||
  fail "pypi.org did not answer"
# Never print the answer of a success: it holds the token.
printf '%s' "$answer" | python3 -c 'import json,sys; a=json.load(sys.stdin); sys.exit(0 if a.get("token") else "pypi.org refused: " + "; ".join(e.get("code","") for e in a.get("errors",[])))' ||
  fail "no trusted publisher accepts this job"
echo "$project: PyPI accepts this job"
