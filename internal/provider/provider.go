// Package provider serves the Cluster Autoscaler's externalgrpc
// CloudProvider contract for the node pools of one Origin Cloud Kubernetes
// cluster.
//
// The autoscaler calls Refresh before every loop. Refresh reads the pools and
// their instances, and the other calls answer from what it read.
package provider

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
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

	cluster   Cluster
	pools     *kubernetesv1beta1.NodePoolClient
	instances *computev1beta1.InstanceClient
	types     *computev1beta1.InstanceTypeClient
	log       *slog.Logger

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

// group is a node pool that is a node group, with its instances.
type group struct {
	pool      *kubernetesv1beta1.NodePool
	instances []*computev1beta1.Instance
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
	// removing are the names of the instances asked to be removed, which
	// run on while they are drained.
	removing map[string]bool
}

// New returns the provider for cluster's node pools. ctx ends the waits on
// operations; client is the Origin Cloud API client.
func New(ctx context.Context, cluster Cluster, client *core.Client, log *slog.Logger) *Provider {
	return &Provider{
		cluster:       cluster,
		pools:         kubernetesv1beta1.NewNodePoolClient(client),
		instances:     computev1beta1.NewInstanceClient(client),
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
	byFullName := map[string]*group{}
	zones := map[string]bool{}
	for pool, err := range p.pools.AllNodePools(ctx, &kubernetesv1beta1.ListNodePoolsRequest{Parent: p.cluster.String()}) {
		if err != nil {
			return fmt.Errorf("listing the node pools: %w", err)
		}
		id := lastSegment(pool.GetName())
		present[id] = true
		if !scalable(pool) {
			continue
		}
		g := &group{pool: pool}
		groups[id] = g
		byFullName[kubernetesHost+pool.GetName()] = g
		zones[lastSegment(pool.GetZone())] = true
	}

	for zone := range zones {
		parent := "projects/" + p.cluster.Project + "/zones/" + zone
		for instance, err := range p.instances.AllInstances(ctx, &computev1beta1.ListInstancesRequest{Parent: parent}) {
			if err != nil {
				return fmt.Errorf("listing the instances of zone %s: %w", zone, err)
			}
			g := byFullName[instance.GetTags()[nodePoolTag]]
			if g != nil && instance.GetState() != computev1beta1.Instance_TERMINATED {
				g.instances = append(g.instances, instance)
			}
		}
	}

	for id, g := range groups {
		slices.SortFunc(g.instances, func(a, b *computev1beta1.Instance) int { return strings.Compare(a.GetName(), b.GetName()) })
		st := p.stateOf(id)
		listed := map[string]bool{}
		for _, instance := range g.instances {
			listed[instance.GetName()] = true
		}
		for name := range st.removing {
			if !listed[name] {
				delete(st.removing, name)
			}
		}
		if p.shortage(id, g) == 0 {
			st.failure = ""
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
		st = &poolState{removing: map[string]bool{}}
		p.state[id] = st
	}
	return st
}

// leaving reports whether an instance is on its way out of its pool.
func (p *Provider) leaving(id string, instance *computev1beta1.Instance) bool {
	switch instance.GetState() {
	case computev1beta1.Instance_SHUTTING_DOWN, computev1beta1.Instance_TERMINATED:
		return true
	case computev1beta1.Instance_FAILED:
		// The pool terminates it and launches another.
		return true
	}
	return p.stateOf(id).removing[instance.GetName()]
}

// staying counts the instances that stay in the pool.
func (p *Provider) staying(id string, g *group) int {
	n := 0
	for _, instance := range g.instances {
		if !p.leaving(id, instance) {
			n++
		}
	}
	return n
}

// shortage counts the nodes the pool is to have and has no instance for.
func (p *Provider) shortage(id string, g *group) int {
	return max(0, int(g.pool.GetNodeCount())-p.staying(id, g))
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
