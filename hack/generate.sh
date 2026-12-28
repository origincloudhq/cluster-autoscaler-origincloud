#!/usr/bin/env bash
# Regenerates internal/protos from externalgrpc.proto, a verbatim copy of
# upstream's contract at the Cluster Autoscaler release below. Needs protoc.
# PROTOC_INCLUDE names the directory of protobuf's own .proto files, where
# protoc doesn't find them by itself.
# To move to another release, change the version and run this.
set -euo pipefail
cd "$(dirname "$0")/.."

CA_VERSION=1.37.0
curl -fsSLo internal/protos/externalgrpc.proto \
  "https://raw.githubusercontent.com/kubernetes/autoscaler/cluster-autoscaler-${CA_VERSION}/cluster-autoscaler/cloudprovider/externalgrpc/protos/externalgrpc.proto"

bin="$(mktemp -d)"
trap 'rm -rf "${bin}"' EXIT
GOBIN="${bin}" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
GOBIN="${bin}" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

mapping="Mexternalgrpc.proto=github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
PATH="${bin}:${PATH}" protoc -I internal/protos ${PROTOC_INCLUDE:+-I "${PROTOC_INCLUDE}"} \
  --go_out=internal/protos --go_opt=paths=source_relative --go_opt="${mapping}" \
  --go-grpc_out=internal/protos --go-grpc_opt=paths=source_relative --go-grpc_opt="${mapping}" \
  externalgrpc.proto
