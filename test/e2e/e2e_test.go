//go:build e2e

// Package e2e runs the real Cluster Autoscaler against the adapter and the
// fake Origin Cloud API, with a Kubernetes API server and etcd and no other
// part of a cluster: the test is the kubelets, the cloud controller manager
// and the scheduler. It needs
//
//   - CLUSTER_AUTOSCALER, the path of the autoscaler's binary,
//   - KUBEBUILDER_ASSETS, the directory with kube-apiserver and etcd.
//
// See hack/e2e.sh.
package e2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	computev1beta1 "go.origincloud.eu/sdk/compute/v1beta1"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/fakeapi"
)

const namespace = "default"

type cluster struct {
	t    *testing.T
	fake *fakeapi.Server
	kube kubernetes.Interface
}

func TestClusterAutoscaler(t *testing.T) {
	autoscaler := os.Getenv("CLUSTER_AUTOSCALER")
	if autoscaler == "" {
		t.Fatal("CLUSTER_AUTOSCALER is not set")
	}
	dir := t.TempDir()

	env := &envtest.Environment{}
	// Loopback only: the API server looks for a default route otherwise.
	args := env.ControlPlane.GetAPIServer().Configure()
	args.Set("bind-address", "127.0.0.1")
	args.Set("advertise-address", "127.0.0.1")
	args.Set("endpoint-reconciler-type", "none")
	config, err := env.Start()
	if err != nil {
		t.Fatalf("starting the API server: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	user, err := env.AddUser(envtest.User{Name: "autoscaler", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}

	fake := fakeapi.New()
	t.Cleanup(fake.Close)
	// Short scale-down times, which only these pools set: the autoscaler's
	// own, set below, is an hour.
	autoscaling := func(maximum int32) *kubernetesv1beta1.NodePool_Autoscaling {
		return &kubernetesv1beta1.NodePool_Autoscaling{MaxNodeCount: maximum, ScaleDownUnneededDuration: durationpb.New(5 * time.Second)}
	}
	for id, maximum := range map[string]int32{"np-web": 2, "np-batch": 2} {
		fake.AddPool(id, &kubernetesv1beta1.NodePool{
			Autoscaling: autoscaling(maximum),
			NodeLabels:  map[string]string{"workload": strings.TrimPrefix(id, "np-")},
			NodeTaints:  []*kubernetesv1beta1.NodeTaint{{Key: "dedicated", Value: "yes", Effect: kubernetesv1beta1.NodeTaint_NO_SCHEDULE}},
		})
	}
	fake.RefuseLaunches("np-batch", "the project's vCPU quota is used up")

	address := freeAddress(t)
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	adapter := filepath.Join(dir, "adapter")
	if out, err := exec.Command("go", "build", "-o", adapter, "../../cmd/origincloud-cluster-autoscaler").CombinedOutput(); err != nil {
		t.Fatalf("building the adapter: %v\n%s", err, out)
	}
	start(t, "adapter", []string{"ORIGINCLOUD_STS_ENDPOINT=" + fake.URL}, adapter,
		"--cluster", fakeapi.Cluster,
		"--listen", address,
		"--api-endpoint", fake.URL,
		"--federated-token-file", write("token", "service-account-token"),
	)
	start(t, "autoscaler", nil, autoscaler,
		"--cloud-provider=externalgrpc",
		"--cloud-config="+write("cloud-config.yaml", "address: "+address+"\ngrpc_timeout: 30s\n"),
		"--kubeconfig="+write("kubeconfig", string(kubeconfig)),
		"--leader-elect=false",
		"--address=127.0.0.1:0",
		"--namespace=kube-system",
		"--scan-interval=2s",
		"--scale-down-unneeded-time=1h",
		"--scale-down-delay-after-add=0s",
		"--unremovable-node-recheck-timeout=2s",
		"--v=4",
	)

	c := &cluster{t: t, fake: fake, kube: kube}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.runNodes(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	t.Run("scale from zero", func(t *testing.T) {
		c.t = t
		c.pod("web-1", "web")
		c.waitForCalls("resize np-web 0->1")
		c.bind("web-1", c.waitForNodes("np-web", 1)[0])
	})

	t.Run("scale up", func(t *testing.T) {
		c.t = t
		c.pod("web-2", "web")
		c.waitForCalls("resize np-web 1->2")
		nodes := c.waitForNodes("np-web", 2)
		c.bind("web-2", nodes[1])
	})

	t.Run("a raised maximum takes effect without a restart", func(t *testing.T) {
		c.t = t
		c.pod("web-3", "web")
		time.Sleep(10 * time.Second)
		if calls := fake.Calls(); slices.Contains(calls, "resize np-web 2->3") {
			t.Fatalf("scaled above the maximum: %q", calls)
		}
		fake.Change("np-web", func(p *kubernetesv1beta1.NodePool) { p.Autoscaling = autoscaling(3) })
		c.waitForCalls("resize np-web 2->3")
		c.bind("web-3", c.waitForNodes("np-web", 3)[2])
	})

	t.Run("scale down of a chosen node", func(t *testing.T) {
		c.t = t
		web2, err := c.kube.CoreV1().Pods(namespace).Get(context.Background(), "web-2", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		c.delete("web-2")
		c.waitForCalls("removeNodes np-web 1")
		if nodes := c.waitForNodes("np-web", 2); slices.Contains(nodes, web2.Spec.NodeName) {
			t.Fatalf("the nodes left are %q, with the empty node %s", nodes, web2.Spec.NodeName)
		}
	})

	t.Run("a refused launch", func(t *testing.T) {
		c.t = t
		c.pod("batch-1", "batch")
		c.waitForCalls("resize np-batch 0->1")
		// The autoscaler gives the node up at once, long before the fifteen
		// minutes it allows a node to appear in.
		c.waitForCalls("resize np-batch 1->0")

		// It took it as out of resources, not as any other failure: it
		// backs the group off and says why.
		c.wait("the group's backoff", func() (bool, string) {
			status, err := c.kube.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "cluster-autoscaler-status", metav1.GetOptions{})
			if err != nil {
				return false, err.Error()
			}
			got := status.Data["status"]
			c.t.Log(got)
			return strings.Contains(got, "LAUNCH_REFUSED") && strings.Contains(got, "quota is used up"), got
		})
	})
}

// freeAddress returns a loopback address that was free just now.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// start runs a program until the test ends, and logs the end of its output
// if the test failed.
func start(t *testing.T, name string, env []string, path string, args ...string) {
	t.Helper()
	logFile, err := os.Create(filepath.Join(t.TempDir(), name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(path, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.Env = append(os.Environ(), env...)
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the %s: %v", name, err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			_, _ = logFile.Seek(0, io.SeekStart)
			data, _ := io.ReadAll(logFile)
			t.Logf("the end of the %s's log:\n%s", name, data[max(0, len(data)-30000):])
		}
		_ = logFile.Close()
	})
}

// runNodes does what the kubelets and the cloud controller manager do: a
// Node for every instance, and none for an instance that is gone.
func (c *cluster) runNodes(ctx context.Context) {
	for ctx.Err() == nil {
		want := map[string]bool{}
		for _, instance := range c.fake.Instances("") {
			name := nodeName(instance)
			want[name] = true
			c.join(ctx, instance)
		}
		nodes, err := c.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err == nil {
			for _, node := range nodes.Items {
				if !want[node.Name] {
					_ = c.kube.CoreV1().Nodes().Delete(ctx, node.Name, metav1.DeleteOptions{})
					_ = c.kube.StorageV1().CSINodes().Delete(ctx, node.Name, metav1.DeleteOptions{})
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func nodeName(instance *computev1beta1.Instance) string {
	return instance.Name[strings.LastIndexByte(instance.Name, '/')+1:]
}

func (c *cluster) join(ctx context.Context, instance *computev1beta1.Instance) {
	nodes := c.kube.CoreV1().Nodes()
	name := nodeName(instance)
	if _, err := nodes.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		return
	}
	full := instance.Tags["kubernetes.origincloudapis.eu/node-pool"]
	pool := c.fake.Pool(full[strings.LastIndexByte(full, '/')+1:])
	labels := map[string]string{
		corev1.LabelHostname:           name,
		corev1.LabelOSStable:           "linux",
		corev1.LabelArchStable:         "amd64",
		corev1.LabelInstanceTypeStable: "gp1.core.2",
		corev1.LabelTopologyZone:       fakeapi.Zone,
		corev1.LabelTopologyRegion:     fakeapi.Region,
	}
	for k, v := range pool.NodeLabels {
		labels[k] = v
	}
	// The kubelet makes the node's CSINode, without which the autoscaler
	// doesn't simulate the node.
	_, err := c.kube.StorageV1().CSINodes().Create(ctx, &storagev1.CSINode{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{}},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return
	}
	node, err := nodes.Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       corev1.NodeSpec{ProviderID: "origincloud://" + instance.Name},
	}, metav1.CreateOptions{})
	if err != nil {
		return
	}
	allocatable := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("1930m"),
		corev1.ResourceMemory: resource.MustParse("7600Mi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	node.Status = corev1.NodeStatus{
		Capacity:    allocatable,
		Allocatable: allocatable,
		Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}},
	}
	if node, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil {
		return
	}
	// The API server taints a new node not-ready, which the node lifecycle
	// controller would lift.
	node.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "yes", Effect: corev1.TaintEffectNoSchedule}}
	_, _ = nodes.Update(ctx, node, metav1.UpdateOptions{})
}

// pod creates a Pod that only a node of the workload's pool can take, and
// marks it unschedulable as the scheduler would.
func (c *cluster) pod(name, workload string) {
	c.t.Helper()
	ctx := context.Background()
	pods := c.kube.CoreV1().Pods(namespace)
	pod, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"workload": workload},
			Tolerations:  []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
			Containers: []corev1.Container{{Name: "app", Image: "app", Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")},
			}}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	if _, err := pods.UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) bind(pod, node string) {
	c.t.Helper()
	err := c.kube.CoreV1().Pods(namespace).Bind(context.Background(), &corev1.Binding{
		ObjectMeta: metav1.ObjectMeta{Name: pod},
		Target:     corev1.ObjectReference{Kind: "Node", Name: node},
	}, metav1.CreateOptions{})
	if err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) delete(pod string) {
	c.t.Helper()
	grace := int64(0)
	if err := c.kube.CoreV1().Pods(namespace).Delete(context.Background(), pod, metav1.DeleteOptions{GracePeriodSeconds: &grace}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) wait(what string, done func() (bool, string)) {
	c.t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		ok, got := done()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("waiting for %s: got %s", what, got)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (c *cluster) waitForCalls(call string) {
	c.t.Helper()
	c.wait(fmt.Sprintf("the call %q", call), func() (bool, string) {
		calls := c.fake.Calls()
		return slices.Contains(calls, call), fmt.Sprintf("%q", calls)
	})
}

// waitForNodes waits until the pool's n instances have joined, and returns
// their nodes' names, oldest first.
func (c *cluster) waitForNodes(pool string, n int) []string {
	c.t.Helper()
	var names []string
	c.wait(fmt.Sprintf("%d nodes of %s", n, pool), func() (bool, string) {
		names = nil
		for _, instance := range c.fake.Instances(pool) {
			node, err := c.kube.CoreV1().Nodes().Get(context.Background(), nodeName(instance), metav1.GetOptions{})
			if err == nil && len(node.Status.Conditions) > 0 {
				names = append(names, node.Name)
			}
		}
		return len(names) == n && len(c.fake.Instances(pool)) == n, fmt.Sprintf("%q", names)
	})
	return names
}
