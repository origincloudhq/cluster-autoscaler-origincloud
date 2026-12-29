// Package provider serves the Cluster Autoscaler's externalgrpc
// CloudProvider contract for the node pools of one Origin Cloud Kubernetes
// cluster.
//
// The autoscaler calls Refresh before every loop. Refresh reads the pools with
// their nodes, and the other calls answer from what it read.
package provider

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	computev1beta1 "go.origincloud.eu/sdk/compute/v1beta1"
	"go.origincloud.eu/sdk/core"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
)

// Provider is the CloudProvider service.
type Provider struct {
	protos.UnimplementedCloudProviderServer

	cluster Cluster
	pools   *kubernetesv1beta1.NodePoolClient
	types   *computev1beta1.InstanceTypeClient
	log     *slog.Logger

	// ctx ends the waits on operations.
	ctx     context.Context
	waiting sync.WaitGroup

	// mu guards what follows, and is held over every change to a pool, so
	// that a refresh never puts back what a change replaced.
	mu     sync.Mutex
	loaded bool
	// groups are the node groups by id, as the last refresh read them.
	groups map[string]*group
	// state outlives a refresh: what the adapter knows of a pool and the API
	// doesn't say.
	state map[string]*poolState
	// instanceTypes never change, so they are read once.
	instanceTypes map[string]*computev1beta1.InstanceType
}

// group is a node pool that is a node group, with its nodes.
type group struct {
	pool *kubernetesv1beta1.NodePool
}

// poolState is what the adapter remembers of a pool.
type poolState struct {
	// attempt counts the resizes that raised the count; only the latest
	// one's outcome matters.
	attempt int
	// failure says why the latest attempt's nodes can't be launched.
	failure string
	// epoch is part of the placeholder IDs.
	epoch int
}

// New returns the provider for cluster's node pools. ctx ends the waits on
// operations; client is the Origin Cloud API client.
func New(ctx context.Context, cluster Cluster, client *core.Client, log *slog.Logger) *Provider {
	return &Provider{
		cluster:       cluster,
		pools:         kubernetesv1beta1.NewNodePoolClient(client),
		types:         computev1beta1.NewInstanceTypeClient(client),
		log:           log,
		ctx:           ctx,
		groups:        map[string]*group{},
		state:         map[string]*poolState{},
		instanceTypes: map[string]*computev1beta1.InstanceType{},
	}
}

// Wait waits until no operation is waited for any more, which New's context
// ends.
func (p *Provider) Wait() { p.waiting.Wait() }

// scalable reports whether a pool is a node group: autoscaling is on, it
// isn't being upgraded, and it can still be changed.
func scalable(pool *kubernetesv1beta1.NodePool) bool {
	return pool.GetAutoscaling() != nil && pool.GetUpgrade() == nil &&
		pool.GetState() != kubernetesv1beta1.NodePool_DELETING && pool.GetState() != kubernetesv1beta1.NodePool_FAILED
}

// refresh reads the node groups. p.mu is held.
func (p *Provider) refresh(ctx context.Context) error {
	groups := map[string]*group{}
	present := map[string]bool{}
	for pool, err := range p.pools.AllNodePools(ctx, &kubernetesv1beta1.ListNodePoolsRequest{Parent: p.cluster.String()}) {
		if err != nil {
			return fmt.Errorf("listing the node pools: %w", err)
		}
		id := lastSegment(pool.GetName())
		present[id] = true
		if scalable(pool) {
			groups[id] = &group{pool: pool}
		}
	}

	for id, g := range groups {
		if shortage(g) == 0 {
			p.stateOf(id).failure = ""
		}
	}
	for id := range p.state {
		if !present[id] {
			delete(p.state, id)
		}
	}
	p.groups, p.loaded = groups, true
	return nil
}

// load refreshes if nothing was read yet. p.mu is held.
func (p *Provider) load(ctx context.Context) error {
	if p.loaded {
		return nil
	}
	if err := p.refresh(ctx); err != nil {
		return apiError(err)
	}
	return nil
}

// group returns the node group of id. p.mu is held.
func (p *Provider) group(ctx context.Context, id string) (*group, error) {
	if err := p.load(ctx); err != nil {
		return nil, err
	}
	g := p.groups[id]
	if g == nil {
		return nil, status.Errorf(codes.NotFound, "there is no node group %q", id)
	}
	return g, nil
}

func (p *Provider) stateOf(id string) *poolState {
	st := p.state[id]
	if st == nil {
		st = &poolState{}
		p.state[id] = st
	}
	return st
}

// leaving reports whether a node is on its way out of its pool.
func leaving(node *kubernetesv1beta1.NodePool_Node) bool {
	// The pool deletes a failed node's instance and launches another.
	return node.GetState() == kubernetesv1beta1.NodePool_Node_REMOVING || node.GetState() == kubernetesv1beta1.NodePool_Node_FAILED
}

// staying counts the nodes that stay in the pool.
func staying(g *group) int {
	n := 0
	for _, node := range g.pool.GetNodes() {
		if !leaving(node) {
			n++
		}
	}
	return n
}

// shortage counts the nodes the pool is to have and has no instance for.
func shortage(g *group) int {
	return max(0, int(g.pool.GetNodeCount())-staying(g))
}

// apiError is the gRPC error for an error of the Origin Cloud API.
func apiError(err error) error {
	code := codes.Internal
	switch core.ReasonOf(err) {
	case "NOT_FOUND":
		code = codes.NotFound
	case "CONFLICT":
		code = codes.FailedPrecondition
	case "BAD_REQUEST":
		code = codes.InvalidArgument
	case "FORBIDDEN":
		code = codes.PermissionDenied
	case "UNAUTHORIZED":
		code = codes.Unauthenticated
	case "SERVICE_UNAVAILABLE":
		code = codes.Unavailable
	}
	return status.Error(code, err.Error())
}

// waitTimeout bounds how long an operation's outcome is waited for. The
// autoscaler gives up on a node long before.
const waitTimeout = 30 * time.Minute
