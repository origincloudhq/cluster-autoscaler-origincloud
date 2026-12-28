#!/usr/bin/env bash
# Runs test/e2e: the real Cluster Autoscaler against the adapter and the fake
# API.
#
#   hack/e2e.sh 1.37.0
#
# It takes the autoscaler's binary out of the release's image, which needs
# Docker, and fetches kube-apiserver and etcd of the same minor version. To
# use others, set CLUSTER_AUTOSCALER and KUBEBUILDER_ASSETS.
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:?usage: hack/e2e.sh <cluster autoscaler version, such as 1.37.0>}"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

if [[ -z "${CLUSTER_AUTOSCALER:-}" ]]; then
  container="$(docker create "registry.k8s.io/autoscaling/cluster-autoscaler:v${version}")"
  docker cp "${container}:/cluster-autoscaler" "${work}/cluster-autoscaler"
  docker rm "${container}" >/dev/null
  export CLUSTER_AUTOSCALER="${work}/cluster-autoscaler"
fi
if [[ -z "${KUBEBUILDER_ASSETS:-}" ]]; then
  KUBEBUILDER_ASSETS="$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.25 \
    use "${version%.*}.x" -p path)"
  export KUBEBUILDER_ASSETS
fi

go test -tags e2e -count 1 -v -timeout 15m ./test/e2e
