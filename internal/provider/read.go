package provider

import (
	"context"
	"fmt"
	"slices"
	"strings"

	computev1beta1 "go.origincloud.eu/sdk/compute/v1beta1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
)

const (
	// outOfResources is the autoscaler's instance error class for which it
	// backs off the node group and tries another.
	outOfResources = 1
	// launchRefused is the error code of a node that can't be launched.
	launchRefused = "LAUNCH_REFUSED"

	defaultUnneededSeconds  = 600
	defaultThresholdPercent = 50
)

// Refresh reads the node pools and their instances.
func (p *Provider) Refresh(ctx context.Context, _ *protos.RefreshRequest) (*protos.RefreshResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.refresh(ctx); err != nil {
		p.log.Error("refresh failed", "error", err)
		return nil, apiError(err)
	}
	return &protos.RefreshResponse{}, nil
}

// Cleanup forgets what was read.
func (p *Provider) Cleanup(context.Context, *protos.CleanupRequest) (*protos.CleanupResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.groups, p.loaded = map[string]*group{}, false
	return &protos.CleanupResponse{}, nil
}

func nodeGroup(id string, g *group) *protos.NodeGroup {
	a := g.pool.GetAutoscaling()
	return &protos.NodeGroup{
		Id:      id,
		MinSize: a.GetMinNodeCount(),
		MaxSize: a.GetMaxNodeCount(),
		Debug: fmt.Sprintf("%s (%s in %s, %d to %d nodes)", id, lastSegment(g.pool.GetInstanceType()),
			lastSegment(g.pool.GetZone()), a.GetMinNodeCount(), a.GetMaxNodeCount()),
	}
}

// NodeGroups returns the cluster's node pools with autoscaling on.
func (p *Provider) NodeGroups(ctx context.Context, _ *protos.NodeGroupsRequest) (*protos.NodeGroupsResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.load(ctx); err != nil {
		return nil, err
	}
	res := &protos.NodeGroupsResponse{}
	for id, g := range p.groups {
		res.NodeGroups = append(res.NodeGroups, nodeGroup(id, g))
	}
	slices.SortFunc(res.NodeGroups, func(a, b *protos.NodeGroup) int { return strings.Compare(a.GetId(), b.GetId()) })
	return res, nil
}

// NodeGroupForNode returns the node's group, found by its provider ID, or a
// group without an id for a node the autoscaler is to leave alone.
func (p *Provider) NodeGroupForNode(ctx context.Context, req *protos.NodeGroupForNodeRequest) (*protos.NodeGroupForNodeResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.load(ctx); err != nil {
		return nil, err
	}
	none := &protos.NodeGroupForNodeResponse{NodeGroup: &protos.NodeGroup{}}
	providerID := req.GetNode().GetProviderID()
	if poolID, _, _, err := parsePlaceholderID(providerID); err == nil {
		if g := p.groups[poolID]; g != nil {
			return &protos.NodeGroupForNodeResponse{NodeGroup: nodeGroup(poolID, g)}, nil
		}
		return none, nil
	}
	name, ok := strings.CutPrefix(providerID, providerIDScheme)
	if !ok {
		return none, nil
	}
	for id, g := range p.groups {
		if slices.ContainsFunc(g.instances, func(i *computev1beta1.Instance) bool { return i.GetName() == name }) {
			return &protos.NodeGroupForNodeResponse{NodeGroup: nodeGroup(id, g)}, nil
		}
	}
	return none, nil
}

// NodeGroupTargetSize returns the pool's node count.
func (p *Provider) NodeGroupTargetSize(ctx context.Context, req *protos.NodeGroupTargetSizeRequest) (*protos.NodeGroupTargetSizeResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, err := p.group(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &protos.NodeGroupTargetSizeResponse{TargetSize: g.pool.GetNodeCount()}, nil
}

// NodeGroupNodes returns the pool's instances, and a placeholder for every
// node that has none yet. A placeholder carries the reason its launch is
// refused, when it is.
func (p *Provider) NodeGroupNodes(ctx context.Context, req *protos.NodeGroupNodesRequest) (*protos.NodeGroupNodesResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	g, err := p.group(ctx, id)
	if err != nil {
		return nil, err
	}
	res := &protos.NodeGroupNodesResponse{}
	for _, instance := range g.instances {
		state := protos.InstanceStatus_unspecified
		switch {
		case p.leaving(id, instance):
			state = protos.InstanceStatus_instanceDeleting
		case instance.GetState() == computev1beta1.Instance_INITIALIZING || instance.GetState() == computev1beta1.Instance_PENDING:
			state = protos.InstanceStatus_instanceCreating
		case instance.GetState() == computev1beta1.Instance_RUNNING:
			state = protos.InstanceStatus_instanceRunning
		}
		res.Instances = append(res.Instances, &protos.Instance{
			Id:     providerIDScheme + instance.GetName(),
			Status: &protos.InstanceStatus{InstanceState: state},
		})
	}
	st := p.stateOf(id)
	for i := range p.shortage(id, g) {
		s := &protos.InstanceStatus{InstanceState: protos.InstanceStatus_instanceCreating}
		if st.failure != "" {
			s.ErrorInfo = &protos.InstanceErrorInfo{
				ErrorCode:          launchRefused,
				ErrorMessage:       st.failure,
				InstanceErrorClass: outOfResources,
			}
		}
		res.Instances = append(res.Instances, &protos.Instance{Id: placeholderID(id, st.epoch, i), Status: s})
	}
	return res, nil
}

// NodeGroupGetOptions returns the pool's scale-down time and threshold, and
// the autoscaler's defaults for the rest.
func (p *Provider) NodeGroupGetOptions(ctx context.Context, req *protos.NodeGroupAutoscalingOptionsRequest) (*protos.NodeGroupAutoscalingOptionsResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, err := p.group(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	opts := req.GetDefaults()
	if opts == nil {
		return nil, status.Error(codes.InvalidArgument, "the request holds no defaults")
	}
	a := g.pool.GetAutoscaling()
	unneeded := a.GetScaleDownUnneededDuration()
	if unneeded == nil {
		unneeded = &durationpb.Duration{Seconds: defaultUnneededSeconds}
	}
	percent := int32(defaultThresholdPercent)
	if a.ScaleDownUtilizationThresholdPercent != nil {
		percent = a.GetScaleDownUtilizationThresholdPercent()
	}
	opts.ScaleDownUnneededDuration = unneeded
	opts.ScaleDownUtilizationThreshold = float64(percent) / 100
	return &protos.NodeGroupAutoscalingOptionsResponse{NodeGroupAutoscalingOptions: opts}, nil
}

// GPULabel returns no label: there are no GPU instance types.
func (p *Provider) GPULabel(context.Context, *protos.GPULabelRequest) (*protos.GPULabelResponse, error) {
	return &protos.GPULabelResponse{}, nil
}

// GetAvailableGPUTypes returns none.
func (p *Provider) GetAvailableGPUTypes(context.Context, *protos.GetAvailableGPUTypesRequest) (*protos.GetAvailableGPUTypesResponse, error) {
	return &protos.GetAvailableGPUTypesResponse{}, nil
}
