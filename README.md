# Cluster Autoscaler for Origin Cloud

This adapter lets the Kubernetes
[Cluster Autoscaler](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler)
scale the node pools of an [Origin Cloud](https://origincloud.eu) Kubernetes
cluster. It serves the autoscaler's
[`externalgrpc`](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler/cloudprovider/externalgrpc)
contract on top of Origin Cloud's public Kubernetes API, so the autoscaler
runs unchanged, with the adapter beside it in the same Pod.

## What it does

- Every node pool of the configured cluster **with autoscaling on** is a node
  group, named by its id (`np-…`), with the pool's minimum and maximum. A pool
  that is being upgraded, deleted or has failed is none until that is over.
- It raises a pool's node count with the pool's `:resize` method, and removes
  the nodes the autoscaler chooses with `:removeNodes`. It never changes a pool
  whose autoscaling is off.
- Nodes are matched to instances by their provider ID,
  `origincloud://projects/{project}/zones/{zone}/instances/{instance}`, as
  Origin Cloud's cloud controller manager sets it.
- A change of a pool's minimum, maximum or scale-down settings takes effect at
  the autoscaler's next loop, with no restart.
- A pool's `scaleDownUnneededDuration` and
  `scaleDownUtilizationThresholdPercent` override the autoscaler's
  `--scale-down-unneeded-time` and `--scale-down-utilization-threshold` for its
  nodes.
- A node that can't be launched, for a quota or for missing capacity, reaches
  the autoscaler as an instance error of class *out of resources*. It backs the
  group off, tries another, and gives the nodes up.
- **Scale from zero:** for an empty pool the autoscaler gets a template node
  with the pool's labels, taints and zone.
- The pricing methods answer `Unimplemented`, so the `price` expander doesn't
  work.

The adapter doesn't create or delete node pools.

### The template node

An estimate of a node that doesn't exist yet. Where it errs, it errs on the
small side: an overestimate would make the autoscaler add nodes that a Pod then
doesn't fit.

| Allocatable | Value |
|---|---|
| CPU | the instance type's vCPUs, less 100m |
| Memory | the instance type's, less 100 MiB (the kubelet's default eviction threshold) and 5 % |
| Ephemeral storage | 85 % of the boot volume |
| Pods | 110 |

Besides the pool's own labels it carries `kubernetes.io/arch=amd64`,
`kubernetes.io/os=linux`, `node.kubernetes.io/instance-type`,
`topology.kubernetes.io/region`, `topology.kubernetes.io/zone` and the CSI
driver's `topology.pvs.csi.origincloud.eu/zone`.

## Configure it

### The adapter

| Flag | Default | |
|---|---|---|
| `--cluster` | required | `projects/{project}/regions/{region}/clusters/{cluster}` |
| `--federated-token-file` | `$ORIGINCLOUD_OIDC_TOKEN_FILE` | the projected service account token to exchange |
| `--listen` | `127.0.0.1:8086` | the gRPC address |
| `--tls-cert-file`, `--tls-key-file`, `--tls-client-ca-file` | none | mutual TLS; required to listen on an address that isn't loopback, since whoever reaches the port can remove nodes |
| `--api-endpoint` | the public APIs | for tests |

`ORIGINCLOUD_STS_ENDPOINT` moves the token exchange.

### Sign-in

The adapter takes no static key. It exchanges a
[projected service account token](https://kubernetes.io/docs/concepts/storage/projected-volumes/#serviceaccounttoken)
at Origin Cloud's STS (audience `https://sts.origincloudapis.eu`) for the access
token of a `WORKLOAD` service account, which needs a federated credential that
trusts the Pod's service account. The file is read again at every exchange, so
a renewed token is picked up. No token is logged.

The service account needs these permissions in the cluster's project:

- `kubernetes.node_pool.get`, `list`, `resize` and `remove_nodes`
- `compute.instance.list`

### In the autoscaler's Pod

```yaml
containers:
  - name: cluster-autoscaler
    image: registry.k8s.io/autoscaling/cluster-autoscaler:v1.37.0
    command:
      - /cluster-autoscaler
      - --cloud-provider=externalgrpc
      - --cloud-config=/config/cloud-config.yaml
    volumeMounts:
      - {name: config, mountPath: /config}
  - name: origincloud
    image: ghcr.io/origincloudhq/cluster-autoscaler-origincloud:<version>
    args:
      - --cluster=projects/<project-id>/regions/eu-central1/clusters/<cluster-id>
      - --federated-token-file=/var/run/origincloud/token
    volumeMounts:
      - {name: token, mountPath: /var/run/origincloud, readOnly: true}
volumes:
  - name: config
    configMap: {name: cluster-autoscaler-config}
  - name: token
    projected:
      sources:
        - serviceAccountToken:
            audience: https://sts.origincloudapis.eu
            path: token
```

with this `cloud-config.yaml`:

```yaml
address: 127.0.0.1:8086
# A call that changes a pool makes several API calls.
grpc_timeout: 30s
```

The autoscaler's RBAC and the rest of its installation are
[upstream's](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler).

## Tested versions

Every change runs the real autoscaler binary of these releases against the
adapter and a fake of the API: scale up, scale down of a chosen node, scale
from zero, a raised maximum and a refused launch.

| Cluster Autoscaler |
|---|
| 1.37.0 |
| 1.36.2 |
| 1.35.3 |

Run the release of your cluster's Kubernetes minor version.

## Limits

- What the adapter knows of a refused launch is in its memory. After a restart,
  nodes that can't be launched show as still coming, and the autoscaler gives
  them up after `--max-node-provision-time` (15 minutes).
- An instance that is being drained after `:removeNodes` is also only known to
  be on its way out until a restart.

## Verify the image

```sh
cosign verify ghcr.io/origincloudhq/cluster-autoscaler-origincloud:<version> \
  --certificate-identity https://github.com/origincloudhq/cluster-autoscaler-origincloud/.github/workflows/image.yml@refs/tags/<version> \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Develop

```sh
go test -race ./...
hack/e2e.sh 1.37.0   # needs Docker
hack/generate.sh     # the gRPC contract's Go code; needs protoc
```

The fake API is in `internal/fakeapi`.

## License

Apache-2.0. `internal/protos/externalgrpc.proto` is the Kubernetes authors',
under the same license.
