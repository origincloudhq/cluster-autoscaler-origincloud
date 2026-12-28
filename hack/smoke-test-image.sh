#!/usr/bin/env bash
# Checks an image: it runs as a user that isn't root, holds CA certificates,
# and its binary starts.
#
#   hack/smoke-test-image.sh <image> [platform]
set -euo pipefail

image="${1:?usage: hack/smoke-test-image.sh <image> [platform]}"
platform=()
if [[ -n "${2:-}" ]]; then platform=(--platform "$2"); fi

user="$(docker image inspect "${image}" --format '{{.Config.User}}')"
if [[ ! "${user}" =~ ^[1-9][0-9]*(:[1-9][0-9]*)?$ ]]; then
  echo "the image runs as '${user}', not as a numeric non-root user"; exit 1
fi
docker run --rm "${platform[@]}" --entrypoint test "${image}" -s /etc/ssl/certs/ca-certificates.crt
help="$(docker run --rm "${platform[@]}" "${image}" --help 2>&1)"
grep -q -- '-cluster string' <<<"${help}" || { echo "unexpected --help:"; echo "${help}"; exit 1; }
