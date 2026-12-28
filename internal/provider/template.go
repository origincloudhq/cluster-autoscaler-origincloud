package provider

import (
	"context"
	"maps"

	computev1beta1 "go.origincloud.eu/sdk/compute/v1beta1"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
)

// What a template node's allocatable leaves of the instance type. An
// overestimate makes the autoscaler add a node a Pod then doesn't fit, again
// and again, so these err on the small side.
const (
	mi = 1 << 20
	gi = 1 << 30

	// The kubelet's default hard eviction threshold, memory.available<100Mi.
	memoryEviction = 100 * mi
	// The safety margin: the memory the guest's kernel reserves before the
	// kubelet counts it, and the CPU the node's own processes use.
	memoryMarginPercent = 5
	cpuMarginMillis     = 100

	// The kubelet's default eviction threshold, nodefs.available<10%, and a
	// margin for the file system and the partitions beside it.
	storageAllocatablePercent = 85
	// The boot volume's size when a pool names none.
	defaultBootVolumeGiB = 30

	// The kubelet's default maximum.
	maxPods = 110

	// The label the Origin Cloud CSI driver sets, which volumes are bound by.
	volumeZoneLabel = "topology.pvs.csi.origincloud.eu/zone"
)

var taintEffects = map[kubernetesv1beta1.NodeTaint_Effect]corev1.TaintEffect{
	kubernetesv1beta1.NodeTaint_NO_SCHEDULE:        corev1.TaintEffectNoSchedule,
	kubernetesv1beta1.NodeTaint_PREFER_NO_SCHEDULE: corev1.TaintEffectPreferNoSchedule,
	kubernetesv1beta1.NodeTaint_NO_EXECUTE:         corev1.TaintEffectNoExecute,
}

// NodeGroupTemplateNodeInfo returns the node the pool would launch, which
// lets the autoscaler scale a pool up from no nodes.
func (p *Provider) NodeGroupTemplateNodeInfo(ctx context.Context, req *protos.NodeGroupTemplateNodeInfoRequest) (*protos.NodeGroupTemplateNodeInfoResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, err := p.group(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	name := "instanceTypes/" + lastSegment(g.pool.GetInstanceType())
	instanceType := p.instanceTypes[name]
	if instanceType == nil {
		if instanceType, err = p.types.GetInstanceType(ctx, &computev1beta1.GetInstanceTypeRequest{Name: name}); err != nil {
			return nil, apiError(err)
		}
		p.instanceTypes[name] = instanceType
	}
	node := templateNode(p.cluster, g.pool, instanceType)
	data, err := node.Marshal()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encoding the template node: %v", err)
	}
	return &protos.NodeGroupTemplateNodeInfoResponse{NodeBytes: data}, nil
}

func templateNode(cluster Cluster, pool *kubernetesv1beta1.NodePool, instanceType *computev1beta1.InstanceType) *corev1.Node {
	name := "template-" + lastSegment(pool.GetName())
	zone := lastSegment(pool.GetZone())

	labels := maps.Clone(pool.GetNodeLabels())
	if labels == nil {
		labels = map[string]string{}
	}
	maps.Copy(labels, map[string]string{
		corev1.LabelArchStable:         "amd64",
		corev1.LabelOSStable:           "linux",
		corev1.LabelHostname:           name,
		corev1.LabelInstanceTypeStable: lastSegment(pool.GetInstanceType()),
		corev1.LabelTopologyRegion:     cluster.Region,
		corev1.LabelTopologyZone:       zone,
		volumeZoneLabel:                zone,
	})

	var taints []corev1.Taint
	for _, t := range pool.GetNodeTaints() {
		taints = append(taints, corev1.Taint{Key: t.GetKey(), Value: t.GetValue(), Effect: taintEffects[t.GetEffect()]})
	}

	cpu := int64(instanceType.GetVcpu()) * 1000
	memory := int64(instanceType.GetMemoryMib()) * mi
	bootGiB := int64(pool.GetBootVolumeSizeGib())
	if bootGiB == 0 {
		bootGiB = defaultBootVolumeGiB
	}
	storage := bootGiB * gi

	resources := func(cpuMillis, memoryBytes, storageBytes int64) corev1.ResourceList {
		return corev1.ResourceList{
			corev1.ResourceCPU:              *resource.NewMilliQuantity(max(0, cpuMillis), resource.DecimalSI),
			corev1.ResourceMemory:           *resource.NewQuantity(max(0, memoryBytes), resource.BinarySI),
			corev1.ResourceEphemeralStorage: *resource.NewQuantity(storageBytes, resource.BinarySI),
			corev1.ResourcePods:             *resource.NewQuantity(maxPods, resource.DecimalSI),
		}
	}

	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       corev1.NodeSpec{Taints: taints},
		Status: corev1.NodeStatus{
			Capacity: resources(cpu, memory, storage),
			Allocatable: resources(
				cpu-cpuMarginMillis,
				memory-memoryEviction-memory*memoryMarginPercent/100,
				storage*storageAllocatablePercent/100,
			),
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}
