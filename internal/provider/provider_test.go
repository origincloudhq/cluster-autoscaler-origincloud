package provider

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"go.origincloud.eu/sdk/core"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/fakeapi"
	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
)

type pool = kubernetesv1beta1.NodePool

func autoscaled(nodes, minimum, maximum int32) *pool {
	return &pool{NodeCount: nodes, Autoscaling: &kubernetesv1beta1.NodePool_Autoscaling{MinNodeCount: minimum, MaxNodeCount: maximum}}
}

// serve returns a client of the provider's gRPC service over a fake API, as
// the autoscaler is one.
func serve(t *testing.T) (*fakeapi.Server, protos.CloudProviderClient) {
	t.Helper()
	fake := fakeapi.New()
	t.Cleanup(fake.Close)
	return fake, connect(t, fake)
}

// connect starts a provider over fake and returns a client of it.
func connect(t *testing.T, fake *fakeapi.Server) protos.CloudProviderClient {
	t.Helper()
	client, err := core.NewClient(t.Context(), core.WithCredentials(core.AccessToken("access-test")),
		core.WithEndpoint(fake.URL), core.WithImpersonateServiceAccount(""), core.WithMaxAttempts(1))
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := ParseCluster(fakeapi.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := New(ctx, cluster, client, slog.New(slog.DiscardHandler))
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	protos.RegisterCloudProviderServer(server, p)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		cancel()
		p.Wait()
	})
	return protos.NewCloudProviderClient(conn)
}

func refresh(t *testing.T, c protos.CloudProviderClient) {
	t.Helper()
	if _, err := c.Refresh(t.Context(), &protos.RefreshRequest{}); err != nil {
		t.Fatal(err)
	}
}

// groups renders the node groups as "id min-max".
func groups(t *testing.T, c protos.CloudProviderClient) []string {
	t.Helper()
	res, err := c.NodeGroups(t.Context(), &protos.NodeGroupsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, g := range res.GetNodeGroups() {
		out = append(out, fmt.Sprintf("%s %d-%d", g.GetId(), g.GetMinSize(), g.GetMaxSize()))
	}
	return out
}

func nodes(t *testing.T, c protos.CloudProviderClient, id string) []*protos.Instance {
	t.Helper()
	res, err := c.NodeGroupNodes(t.Context(), &protos.NodeGroupNodesRequest{Id: id})
	if err != nil {
		t.Fatal(err)
	}
	return res.GetInstances()
}

func targetSize(t *testing.T, c protos.CloudProviderClient, id string) int32 {
	t.Helper()
	res, err := c.NodeGroupTargetSize(t.Context(), &protos.NodeGroupTargetSizeRequest{Id: id})
	if err != nil {
		t.Fatal(err)
	}
	return res.GetTargetSize()
}

func increase(t *testing.T, c protos.CloudProviderClient, id string, delta int32) error {
	t.Helper()
	_, err := c.NodeGroupIncreaseSize(t.Context(), &protos.NodeGroupIncreaseSizeRequest{Id: id, Delta: delta})
	return err
}

func deleteNodes(t *testing.T, c protos.CloudProviderClient, id string, providerIDs ...string) error {
	t.Helper()
	req := &protos.NodeGroupDeleteNodesRequest{Id: id}
	for _, providerID := range providerIDs {
		req.Nodes = append(req.Nodes, &protos.ExternalGrpcNode{ProviderID: providerID})
	}
	_, err := c.NodeGroupDeleteNodes(t.Context(), req)
	return err
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("got %v, want %v", err, code)
	}
}

func wantCalls(t *testing.T, fake *fakeapi.Server, want ...string) {
	t.Helper()
	if got := fake.Calls(); !slices.Equal(got, want) {
		t.Fatalf("the API was changed by %q, want %q", got, want)
	}
}

func TestOnlyAutoscaledPoolsThatCanBeScaledAreNodeGroups(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-on", autoscaled(1, 0, 3))
	fake.AddPool("np-off", &pool{NodeCount: 1})
	upgrading := autoscaled(1, 0, 3)
	upgrading.Upgrade = &kubernetesv1beta1.NodePool_Upgrade{State: kubernetesv1beta1.NodePool_Upgrade_PAUSED}
	fake.AddPool("np-upgrading", upgrading)
	failed := autoscaled(0, 0, 3)
	failed.State = kubernetesv1beta1.NodePool_FAILED
	fake.AddPool("np-failed", failed)
	deleting := autoscaled(0, 0, 3)
	deleting.State = kubernetesv1beta1.NodePool_DELETING
	fake.AddPool("np-deleting", deleting)

	refresh(t, c)
	if got, want := groups(t, c), []string{"np-on 0-3"}; !slices.Equal(got, want) {
		t.Fatalf("groups = %q, want %q", got, want)
	}

	// A node of a pool that is no group is left alone.
	res, err := c.NodeGroupForNode(t.Context(), &protos.NodeGroupForNodeRequest{Node: &protos.ExternalGrpcNode{
		ProviderID: providerIDOf(fake.Nodes("np-off")[0].GetInstance()),
	}})
	if err != nil || res.GetNodeGroup().GetId() != "" {
		t.Fatalf("group of a node of an unscaled pool = %v, %v", res.GetNodeGroup(), err)
	}

	// The upgrade is done.
	fake.Change("np-upgrading", func(p *pool) { p.Upgrade = nil })
	refresh(t, c)
	if got, want := groups(t, c), []string{"np-on 0-3", "np-upgrading 0-3"}; !slices.Equal(got, want) {
		t.Fatalf("groups after the upgrade = %q, want %q", got, want)
	}
}

func TestNodesAreMatchedByProviderID(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(2, 0, 3))
	fake.AddPool("np-b", autoscaled(1, 0, 3))
	refresh(t, c)

	for _, id := range []string{"np-a", "np-b"} {
		got := nodes(t, c, id)
		want := fake.Nodes(id)
		if len(got) != len(want) {
			t.Fatalf("%s has %d nodes, want %d", id, len(got), len(want))
		}
		for i, node := range want {
			providerID := "origincloud://" + strings.TrimPrefix(node.GetInstance(), "//compute.origincloudapis.eu/")
			if got[i].GetId() != providerID || got[i].GetStatus().GetInstanceState() != protos.InstanceStatus_instanceRunning {
				t.Fatalf("node %d of %s = %v, want %s running", i, id, got[i], providerID)
			}
			res, err := c.NodeGroupForNode(t.Context(), &protos.NodeGroupForNodeRequest{Node: &protos.ExternalGrpcNode{ProviderID: providerID}})
			if err != nil || res.GetNodeGroup().GetId() != id {
				t.Fatalf("group of %s = %v, %v", providerID, res.GetNodeGroup(), err)
			}
		}
	}
	for _, providerID := range []string{"", "aws:///zone/i-1", "origincloud://projects/my-project/zones/eu-central1-az1/instances/i-none"} {
		res, err := c.NodeGroupForNode(t.Context(), &protos.NodeGroupForNodeRequest{Node: &protos.ExternalGrpcNode{ProviderID: providerID}})
		if err != nil || res.GetNodeGroup().GetId() != "" {
			t.Fatalf("group of %q = %v, %v; want none", providerID, res.GetNodeGroup(), err)
		}
	}
}

func TestIncreaseSizeResizesWithTheExpectedCount(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(1, 0, 3))
	refresh(t, c)

	// Another caller changed the count after the refresh.
	fake.Change("np-a", func(p *pool) { p.NodeCount = 2 })
	if err := increase(t, c, "np-a", 1); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "resize np-a 2->3")
	if got := targetSize(t, c, "np-a"); got != 3 {
		t.Fatalf("target size = %d, want 3", got)
	}

	wantCode(t, increase(t, c, "np-a", 1), codes.InvalidArgument)
	wantCode(t, increase(t, c, "np-a", 0), codes.InvalidArgument)
	wantCode(t, increase(t, c, "np-none", 1), codes.NotFound)

	// An upgrade that started after the refresh.
	fake.Change("np-a", func(p *pool) { p.Upgrade = &kubernetesv1beta1.NodePool_Upgrade{} })
	wantCode(t, increase(t, c, "np-a", 1), codes.FailedPrecondition)
	wantCalls(t, fake, "resize np-a 2->3")
}

// placeholders waits until the group's nodes without an instance carry an
// error, or not, and returns them.
func placeholders(t *testing.T, c protos.CloudProviderClient, id string, failed bool) []*protos.Instance {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var out []*protos.Instance
		for _, n := range nodes(t, c, id) {
			if strings.HasPrefix(n.GetId(), placeholderPrefix) {
				out = append(out, n)
			}
		}
		if len(out) == 0 || (out[0].GetStatus().GetErrorInfo() != nil) == failed {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("placeholders = %v, want failed = %v", out, failed)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestARefusedLaunchIsAnOutOfResourcesInstanceError(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(1, 0, 5))
	fake.RefuseLaunches("np-a", "the project's vCPU quota is used up")
	refresh(t, c)

	if err := increase(t, c, "np-a", 2); err != nil {
		t.Fatal(err)
	}
	got := placeholders(t, c, "np-a", true)
	if len(got) != 2 {
		t.Fatalf("placeholders = %v, want 2", got)
	}
	for _, n := range got {
		info := n.GetStatus().GetErrorInfo()
		if n.GetStatus().GetInstanceState() != protos.InstanceStatus_instanceCreating || info.GetInstanceErrorClass() != 1 ||
			info.GetErrorCode() == "" || !strings.Contains(info.GetErrorMessage(), "quota is used up") {
			t.Fatalf("placeholder = %v", n)
		}
		res, err := c.NodeGroupForNode(t.Context(), &protos.NodeGroupForNodeRequest{Node: &protos.ExternalGrpcNode{ProviderID: n.GetId()}})
		if err != nil || res.GetNodeGroup().GetId() != "np-a" {
			t.Fatalf("group of placeholder = %v, %v", res.GetNodeGroup(), err)
		}
	}
	// The error outlives a refresh while the nodes are missing.
	refresh(t, c)
	if got := placeholders(t, c, "np-a", true); len(got) != 2 {
		t.Fatalf("placeholders after a refresh = %v", got)
	}

	// The autoscaler gives up on them: the count goes down, no node goes.
	if err := deleteNodes(t, c, "np-a", got[0].GetId(), got[1].GetId()); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "resize np-a 1->3", "resize np-a 3->1")
	if got := placeholders(t, c, "np-a", true); len(got) != 0 {
		t.Fatalf("placeholders after giving up = %v", got)
	}
	// Giving up on them again changes nothing.
	if err := deleteNodes(t, c, "np-a", got[0].GetId()); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "resize np-a 1->3", "resize np-a 3->1")

	// A later attempt that works has placeholders of its own and no error.
	fake.RefuseLaunches("np-a", "")
	if err := increase(t, c, "np-a", 1); err != nil {
		t.Fatal(err)
	}
	refresh(t, c)
	if got := nodes(t, c, "np-a"); len(got) != 2 || got[1].GetStatus().GetErrorInfo() != nil {
		t.Fatalf("nodes = %v, want 2 instances", got)
	}
}

func TestDecreaseTargetSizeGivesUpOnlyNodesWithoutAnInstance(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(1, 1, 5))
	fake.RefuseLaunches("np-a", "no capacity")
	refresh(t, c)
	if err := increase(t, c, "np-a", 2); err != nil {
		t.Fatal(err)
	}
	decrease := func(delta int32) error {
		_, err := c.NodeGroupDecreaseTargetSize(t.Context(), &protos.NodeGroupDecreaseTargetSizeRequest{Id: "np-a", Delta: delta})
		return err
	}
	wantCode(t, decrease(1), codes.InvalidArgument)
	wantCode(t, decrease(-3), codes.InvalidArgument)
	if err := decrease(-2); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "resize np-a 1->3", "resize np-a 3->1")
}

func TestDeleteNodesRemovesTheChosenNodes(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(3, 1, 5))
	fake.AddPool("np-b", autoscaled(1, 0, 5))
	refresh(t, c)
	instances := fake.Nodes("np-a")
	second := providerIDOf(instances[1].GetInstance())
	other := providerIDOf(fake.Nodes("np-b")[0].GetInstance())

	// A node of another pool: nothing is removed.
	wantCode(t, deleteNodes(t, c, "np-a", second, other), codes.InvalidArgument)
	// Below the minimum: nothing is removed.
	wantCode(t, deleteNodes(t, c, "np-a", second, providerIDOf(instances[0].GetInstance()), providerIDOf(instances[2].GetInstance())),
		codes.FailedPrecondition)
	wantCalls(t, fake)

	fake.Drain(true)
	if err := deleteNodes(t, c, "np-a", second); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "removeNodes np-a 1")
	if got := targetSize(t, c, "np-a"); got != 2 {
		t.Fatalf("target size = %d, want 2", got)
	}
	// Still listed while it is drained, and on its way out.
	got := nodes(t, c, "np-a")
	if len(got) != 3 || got[1].GetStatus().GetInstanceState() != protos.InstanceStatus_instanceDeleting {
		t.Fatalf("nodes = %v", got)
	}
	// Asked again, it isn't removed twice.
	if err := deleteNodes(t, c, "np-a", second); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "removeNodes np-a 1")
}

func TestDeleteNodesRefusesAPoolWithoutAutoscaling(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(2, 0, 5))
	refresh(t, c)
	providerID := providerIDOf(fake.Nodes("np-a")[0].GetInstance())

	// Autoscaling is turned off after the refresh; the API would still
	// remove the node.
	fake.Change("np-a", func(p *pool) { p.Autoscaling = nil })
	wantCode(t, deleteNodes(t, c, "np-a", providerID), codes.FailedPrecondition)
	wantCalls(t, fake)
}

func TestAChangeOfAPoolsSettingsIsSeenAtTheNextRefresh(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(1, 0, 3))
	refresh(t, c)

	defaults := &protos.NodeGroupAutoscalingOptions{
		ScaleDownUtilizationThreshold: 0.9, ScaleDownUnneededDuration: durationpb.New(time.Hour),
		ScaleDownUnreadyDuration: durationpb.New(2 * time.Hour),
	}
	options := func() (float64, time.Duration, time.Duration) {
		res, err := c.NodeGroupGetOptions(t.Context(), &protos.NodeGroupAutoscalingOptionsRequest{Id: "np-a", Defaults: defaults})
		if err != nil {
			t.Fatal(err)
		}
		o := res.GetNodeGroupAutoscalingOptions()
		return o.GetScaleDownUtilizationThreshold(), o.GetScaleDownUnneededDuration().AsDuration(), o.GetScaleDownUnreadyDuration().AsDuration()
	}
	// The API's defaults, and the autoscaler's for what a pool doesn't set.
	if threshold, unneeded, unready := options(); threshold != 0.5 || unneeded != 10*time.Minute || unready != 2*time.Hour {
		t.Fatalf("options = %v, %v, %v", threshold, unneeded, unready)
	}

	fake.Change("np-a", func(p *pool) {
		percent := int32(70)
		p.Autoscaling = &kubernetesv1beta1.NodePool_Autoscaling{
			MinNodeCount: 1, MaxNodeCount: 7,
			ScaleDownUnneededDuration:            durationpb.New(30 * time.Minute),
			ScaleDownUtilizationThresholdPercent: &percent,
		}
	})
	refresh(t, c)
	if got, want := groups(t, c), []string{"np-a 1-7"}; !slices.Equal(got, want) {
		t.Fatalf("groups = %q, want %q", got, want)
	}
	if threshold, unneeded, _ := options(); threshold != 0.7 || unneeded != 30*time.Minute {
		t.Fatalf("options = %v, %v", threshold, unneeded)
	}
}

func TestTemplateNodeOfAnEmptyPool(t *testing.T) {
	fake, c := serve(t)
	p := autoscaled(0, 0, 3)
	p.NodeLabels = map[string]string{"workload": "batch"}
	p.NodeTaints = []*kubernetesv1beta1.NodeTaint{{Key: "dedicated", Value: "batch", Effect: kubernetesv1beta1.NodeTaint_NO_SCHEDULE}}
	p.BootVolumeSizeGib = 100
	fake.AddPool("np-a", p)
	refresh(t, c)

	res, err := c.NodeGroupTemplateNodeInfo(t.Context(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "np-a"})
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{}
	if err := node.Unmarshal(res.GetNodeBytes()); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"workload": "batch", "topology.kubernetes.io/zone": fakeapi.Zone, "topology.kubernetes.io/region": fakeapi.Region,
		"node.kubernetes.io/instance-type": "gp1.core.2", "kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64",
	} {
		if node.Labels[key] != want {
			t.Errorf("label %s = %q, want %q", key, node.Labels[key], want)
		}
	}
	if len(node.Spec.Taints) != 1 || node.Spec.Taints[0] != (corev1.Taint{Key: "dedicated", Value: "batch", Effect: corev1.TaintEffectNoSchedule}) {
		t.Errorf("taints = %v", node.Spec.Taints)
	}
	a := node.Status.Allocatable
	// 2 vCPUs less 100m; 8192 MiB less 100 MiB and 5 %; 85 % of 100 GiB.
	if got := a.Cpu().MilliValue(); got != 1900 {
		t.Errorf("cpu = %dm", got)
	}
	if got, want := a.Memory().Value(), int64(8192<<20-100<<20-(8192<<20)*5/100); got != want {
		t.Errorf("memory = %d, want %d", got, want)
	}
	if got := a.StorageEphemeral().Value(); got != 85<<30 {
		t.Errorf("ephemeral storage = %d", got)
	}
	if got := a.Pods().Value(); got != 110 {
		t.Errorf("pods = %d", got)
	}
	if c := node.Status.Capacity; c.Cpu().MilliValue() != 2000 || c.Memory().Value() != 8192<<20 {
		t.Errorf("capacity = %v", c)
	}
}

func TestAFailedRefreshKeepsWhatWasRead(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(1, 0, 3))
	refresh(t, c)
	fake.Fail(true)
	_, err := c.Refresh(t.Context(), &protos.RefreshRequest{})
	wantCode(t, err, codes.Unavailable)
	if got := groups(t, c); len(got) != 1 {
		t.Fatalf("groups = %q", got)
	}
}

// states returns the states of the group's nodes and placeholders, in order.
func states(t *testing.T, c protos.CloudProviderClient, id string) []protos.InstanceStatus_InstanceState {
	t.Helper()
	var out []protos.InstanceStatus_InstanceState
	for _, n := range nodes(t, c, id) {
		out = append(out, n.GetStatus().GetInstanceState())
	}
	return out
}

func TestNodeStatesComeFromThePool(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(5, 0, 5))
	for i, state := range []kubernetesv1beta1.NodePool_Node_State{
		kubernetesv1beta1.NodePool_Node_PROVISIONING, kubernetesv1beta1.NodePool_Node_RUNNING,
		kubernetesv1beta1.NodePool_Node_STOPPED, kubernetesv1beta1.NodePool_Node_REMOVING,
		kubernetesv1beta1.NodePool_Node_FAILED,
	} {
		fake.SetNodeState(fake.Nodes("np-a")[i].GetInstance(), state)
	}
	refresh(t, c)
	// The leaving two aren't counted: as many nodes are still to come.
	want := []protos.InstanceStatus_InstanceState{
		protos.InstanceStatus_instanceCreating, protos.InstanceStatus_instanceRunning,
		protos.InstanceStatus_unspecified, protos.InstanceStatus_instanceDeleting,
		protos.InstanceStatus_instanceDeleting,
		protos.InstanceStatus_instanceCreating, protos.InstanceStatus_instanceCreating,
	}
	if got := states(t, c, "np-a"); !slices.Equal(got, want) {
		t.Fatalf("states = %v, want %v", got, want)
	}
}

func TestANodeBeingRemovedIsDeletingAfterARestart(t *testing.T) {
	fake, c := serve(t)
	fake.AddPool("np-a", autoscaled(2, 0, 3))
	providerID := providerIDOf(fake.Nodes("np-a")[0].GetInstance())
	fake.Drain(true)
	refresh(t, c)
	if err := deleteNodes(t, c, "np-a", providerID); err != nil {
		t.Fatal(err)
	}

	// Another adapter, which knows only what the API says.
	restarted := connect(t, fake)
	refresh(t, restarted)
	want := []protos.InstanceStatus_InstanceState{protos.InstanceStatus_instanceDeleting, protos.InstanceStatus_instanceRunning}
	if got := states(t, restarted, "np-a"); !slices.Equal(got, want) {
		t.Fatalf("states = %v, want %v", got, want)
	}
	if err := deleteNodes(t, restarted, "np-a", providerID); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, fake, "removeNodes np-a 1")

	// The node is drained.
	fake.Drain(false)
	refresh(t, restarted)
	if got := states(t, restarted, "np-a"); !slices.Equal(got, want[1:]) {
		t.Fatalf("states = %v, want %v", got, want[1:])
	}
}

func TestPricingIsUnimplemented(t *testing.T) {
	_, c := serve(t)
	_, err := c.PricingNodePrice(t.Context(), &protos.PricingNodePriceRequest{})
	wantCode(t, err, codes.Unimplemented)
	_, err = c.PricingPodPrice(t.Context(), &protos.PricingPodPriceRequest{})
	wantCode(t, err, codes.Unimplemented)
}

func TestParseCluster(t *testing.T) {
	for _, name := range []string{fakeapi.Cluster, "//kubernetes.origincloudapis.eu/" + fakeapi.Cluster} {
		if got, err := ParseCluster(name); err != nil || got.String() != fakeapi.Cluster || got.Region != fakeapi.Region {
			t.Errorf("ParseCluster(%q) = %v, %v", name, got, err)
		}
	}
	for _, name := range []string{"", "cls-test", fakeapi.Cluster + "/nodePools/np-a", "projects//regions/r/clusters/c"} {
		if _, err := ParseCluster(name); err == nil {
			t.Errorf("ParseCluster(%q) succeeded", name)
		}
	}
}
