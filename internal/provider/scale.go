package provider

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"
	"go.origincloud.eu/sdk/core"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
)

// fresh reads the group's pool again, so that a change is decided on what it
// is now, and refuses a pool that is no node group any more. p.mu is held.
func (p *Provider) fresh(ctx context.Context, g *group) error {
	pool, err := p.pools.GetNodePool(ctx, &kubernetesv1beta1.GetNodePoolRequest{Name: g.pool.GetName()})
	if err != nil {
		return apiError(err)
	}
	if !scalable(pool) {
		return status.Errorf(codes.FailedPrecondition,
			"node pool %s can't be scaled: its autoscaling is off, or it is being upgraded, deleted or has failed", lastSegment(pool.GetName()))
	}
	g.pool = pool
	return nil
}

// resize sets the pool's node count with its `:resize` method, which never
// removes a node. p.mu is held.
func (p *Provider) resize(ctx context.Context, g *group, count int32) (*core.Operation[*kubernetesv1beta1.NodePool], error) {
	op, err := p.pools.ResizeNodePool(ctx, &kubernetesv1beta1.ResizeNodePoolRequest{
		Name:              g.pool.GetName(),
		NodeCount:         count,
		ExpectedNodeCount: g.pool.GetNodeCount(),
		RequestId:         uuid.NewString(),
	})
	if err != nil {
		return nil, apiError(err)
	}
	p.log.Info("resized node pool", "pool", g.pool.GetName(), "from", g.pool.GetNodeCount(), "to", count, "operation", op.Name())
	g.pool.NodeCount = count
	return op, nil
}

// NodeGroupIncreaseSize raises the pool's node count. It doesn't wait for the
// nodes; a launch that is refused shows on the group's placeholders.
func (p *Provider) NodeGroupIncreaseSize(ctx context.Context, req *protos.NodeGroupIncreaseSizeRequest) (*protos.NodeGroupIncreaseSizeResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	g, err := p.group(ctx, id)
	if err != nil {
		return nil, err
	}
	delta := req.GetDelta()
	if delta <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "the increase must be positive, got %d", delta)
	}
	if err := p.fresh(ctx, g); err != nil {
		return nil, err
	}
	count := int64(g.pool.GetNodeCount()) + int64(delta)
	if maximum := g.pool.GetAutoscaling().GetMaxNodeCount(); count > int64(maximum) {
		return nil, status.Errorf(codes.InvalidArgument, "%d nodes are above the maximum of %d", count, maximum)
	}
	op, err := p.resize(ctx, g, int32(count))
	if err != nil {
		return nil, err
	}
	st := p.stateOf(id)
	st.attempt++
	if st.failure != "" {
		st.failure = ""
		st.epoch++
	}
	p.watch(id, st.attempt, op)
	return &protos.NodeGroupIncreaseSizeResponse{}, nil
}

// watch waits for a raise's operation, and records why its nodes can't be
// launched if it fails for that.
func (p *Provider) watch(id string, attempt int, op *core.Operation[*kubernetesv1beta1.NodePool]) {
	p.waiting.Go(func() {
		ctx, cancel := context.WithTimeout(p.ctx, waitTimeout)
		defer cancel()
		_, err := op.Wait(ctx)
		if err == nil {
			return
		}
		p.log.Warn("resize operation failed", "pool", id, "operation", op.Name(), "error", err)
		// The API fails the operation with FAILED_PRECONDITION when a node
		// can't be launched, for a quota or for missing capacity.
		var apiErr *core.Error
		if !errors.As(err, &apiErr) || apiErr.Status != "FAILED_PRECONDITION" {
			return
		}

		p.mu.Lock()
		defer p.mu.Unlock()
		g := p.groups[id]
		if g == nil || p.stateOf(id).attempt != attempt {
			return
		}
		reason := apiErr.Message
		pool, err := p.pools.GetNodePool(ctx, &kubernetesv1beta1.GetNodePoolRequest{Name: g.pool.GetName()})
		switch {
		case err != nil:
			p.log.Warn("reading the pool after a failed resize", "pool", id, "error", err)
		case !scalable(pool):
			// An upgrade paused, or the pool failed: not a launch.
			return
		case pool.GetStateReason() != "":
			reason = pool.GetStateReason()
		}
		p.stateOf(id).failure = reason
	})
}

// NodeGroupDecreaseTargetSize lowers the node count by nodes that have no
// instance. delta is negative.
func (p *Provider) NodeGroupDecreaseTargetSize(ctx context.Context, req *protos.NodeGroupDecreaseTargetSizeRequest) (*protos.NodeGroupDecreaseTargetSizeResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	g, err := p.group(ctx, id)
	if err != nil {
		return nil, err
	}
	delta := req.GetDelta()
	if delta >= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "the decrease must be negative, got %d", delta)
	}
	if err := p.fresh(ctx, g); err != nil {
		return nil, err
	}
	count := int64(g.pool.GetNodeCount()) + int64(delta)
	if count < int64(staying(g)) {
		return nil, status.Errorf(codes.InvalidArgument, "%d nodes are fewer than the %d that are launched", count, staying(g))
	}
	if minimum := g.pool.GetAutoscaling().GetMinNodeCount(); count < int64(minimum) {
		return nil, status.Errorf(codes.InvalidArgument, "%d nodes are below the minimum of %d", count, minimum)
	}
	if _, err := p.resize(ctx, g, int32(count)); err != nil {
		return nil, err
	}
	p.gaveUp(id, g)
	return &protos.NodeGroupDecreaseTargetSizeResponse{}, nil
}

// gaveUp follows the lowering of a count by placeholders.
func (p *Provider) gaveUp(id string, g *group) {
	st := p.stateOf(id)
	st.attempt++
	st.epoch++
	if shortage(g) == 0 {
		st.failure = ""
	}
}

// NodeGroupDeleteNodes removes the chosen nodes with the pool's
// `:removeNodes` method, and gives up the chosen placeholders by lowering the
// count. It removes nothing when one of the nodes isn't the pool's.
func (p *Provider) NodeGroupDeleteNodes(ctx context.Context, req *protos.NodeGroupDeleteNodesRequest) (*protos.NodeGroupDeleteNodesResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	g, err := p.group(ctx, id)
	if err != nil {
		return nil, err
	}
	// `:removeNodes` also accepts a pool without autoscaling, so the pool is
	// read again and refused here.
	if err := p.fresh(ctx, g); err != nil {
		return nil, err
	}

	st := p.stateOf(id)
	var remove []*kubernetesv1beta1.NodePool_Node
	placeholders := map[int]bool{}
	for _, node := range req.GetNodes() {
		providerID := node.GetProviderID()
		if poolID, epoch, i, err := parsePlaceholderID(providerID); err == nil {
			if poolID != id {
				return nil, status.Errorf(codes.InvalidArgument, "%s is not a node of node pool %s", providerID, id)
			}
			// One that was given up already is gone.
			if epoch == st.epoch {
				placeholders[i] = true
			}
			continue
		}
		index := slices.IndexFunc(g.pool.GetNodes(), func(n *kubernetesv1beta1.NodePool_Node) bool { return providerIDOf(n.GetInstance()) == providerID })
		if index < 0 {
			return nil, status.Errorf(codes.InvalidArgument, "node %s (provider ID %q) is not a node of node pool %s", node.GetName(), providerID, id)
		}
		if n := g.pool.GetNodes()[index]; !leaving(n) && !slices.Contains(remove, n) {
			remove = append(remove, n)
		}
	}

	minimum := int(g.pool.GetAutoscaling().GetMinNodeCount())
	if len(remove) > 0 {
		if int(g.pool.GetNodeCount())-len(remove) < minimum {
			return nil, status.Errorf(codes.FailedPrecondition, "removing %d nodes would leave node pool %s below its minimum of %d", len(remove), id, minimum)
		}
		instances := make([]string, len(remove))
		for i, node := range remove {
			instances[i] = node.GetInstance()
		}
		op, err := p.pools.RemoveNodes(ctx, &kubernetesv1beta1.RemoveNodesRequest{
			Name:      g.pool.GetName(),
			Instances: instances,
			RequestId: uuid.NewString(),
		})
		if err != nil {
			return nil, apiError(err)
		}
		p.log.Info("removing nodes", "pool", g.pool.GetName(), "instances", instances, "operation", op.Name())
		// What the API shows from now on, until the pool is read again.
		for _, node := range remove {
			node.State = kubernetesv1beta1.NodePool_Node_REMOVING
		}
		g.pool.NodeCount -= int32(len(remove))
	}

	// Only nodes that have no instance can be given up, and not below the
	// minimum.
	if n := min(len(placeholders), shortage(g), int(g.pool.GetNodeCount())-minimum); n > 0 {
		if len(remove) > 0 {
			if err := p.fresh(ctx, g); err != nil {
				return nil, err
			}
		}
		if _, err := p.resize(ctx, g, g.pool.GetNodeCount()-int32(n)); err != nil {
			return nil, err
		}
		p.gaveUp(id, g)
	}
	return &protos.NodeGroupDeleteNodesResponse{}, nil
}
