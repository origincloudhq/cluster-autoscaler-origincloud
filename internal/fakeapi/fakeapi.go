// Package fakeapi is a fake of the parts of Origin Cloud's REST APIs the
// adapter calls, for tests: the STS token exchange, node pools and their
// operations, a zone's instances and the instance catalog. It behaves as the
// API documents: what it refuses, and how.
package fakeapi

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	computev1beta1 "go.origincloud.eu/sdk/compute/v1beta1"
	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// The names the fake's resources are in.
const (
	Project = "my-project"
	Region  = "eu-central1"
	Zone    = "eu-central1-az1"
	Cluster = "projects/" + Project + "/regions/" + Region + "/clusters/cls-test"
)

const nodePoolTag = "kubernetes.origincloudapis.eu/node-pool"

// Server is the fake. Its methods are safe for concurrent use.
type Server struct {
	// URL is the base URL of every API of the fake.
	URL string

	http *httptest.Server

	mu         sync.Mutex
	pools      []*kubernetesv1beta1.NodePool
	instances  []*computev1beta1.Instance
	types      map[string]*computev1beta1.InstanceType
	operations map[string]*longrunningpb.Operation
	refused    map[string]string
	subjects   []string
	calls      []string
	serial     int
	tokens     int
	lifetime   int
	failing    bool
}

// New starts a fake with the instance types `gp1.core.2` (2 vCPU, 8 GiB).
// Close it when done.
func New() *Server {
	s := &Server{
		types: map[string]*computev1beta1.InstanceType{
			"gp1.core.2": {Name: "instanceTypes/gp1.core.2", Vcpu: 2, MemoryMib: 8192, Available: true},
		},
		operations: map[string]*longrunningpb.Operation{},
		refused:    map[string]string{},
		lifetime:   3600,
	}
	s.http = httptest.NewServer(s)
	s.URL = s.http.URL
	return s
}

// Close stops the fake.
func (s *Server) Close() { s.http.Close() }

// PoolName returns the name of the cluster's pool of id.
func PoolName(id string) string { return Cluster + "/nodePools/" + id }

// AddPool adds a running pool with the instances of its node count. Its name,
// zone and instance type are filled in when empty.
func (s *Server) AddPool(id string, pool *kubernetesv1beta1.NodePool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pool = proto.Clone(pool).(*kubernetesv1beta1.NodePool)
	pool.Name = PoolName(id)
	if pool.Zone == "" {
		pool.Zone = "//location.origincloudapis.eu/zones/" + Zone
	}
	if pool.InstanceType == "" {
		pool.InstanceType = "//compute.origincloudapis.eu/instanceTypes/gp1.core.2"
	}
	if pool.State == kubernetesv1beta1.NodePool_STATE_UNSPECIFIED {
		pool.State = kubernetesv1beta1.NodePool_RUNNING
	}
	s.pools = append(s.pools, pool)
	for range pool.NodeCount {
		s.launch(pool)
	}
}

// Change changes a pool as another caller of the API would.
func (s *Server) Change(id string, change func(*kubernetesv1beta1.NodePool)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s.pool(PoolName(id)))
}

// Pool returns a copy of the pool of id.
func (s *Server) Pool(id string) *kubernetesv1beta1.NodePool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.Clone(s.pool(PoolName(id))).(*kubernetesv1beta1.NodePool)
}

// Instances returns copies of the pool's instances, or of every instance for
// an empty id.
func (s *Server) Instances(id string) []*computev1beta1.Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*computev1beta1.Instance
	for _, instance := range s.instances {
		if id == "" || instance.Tags[nodePoolTag] == fullPoolName(PoolName(id)) {
			out = append(out, proto.Clone(instance).(*computev1beta1.Instance))
		}
	}
	return out
}

// SetInstanceState changes the state of the instance named.
func (s *Server) SetInstanceState(name string, state computev1beta1.Instance_State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, instance := range s.instances {
		if instance.Name == name {
			instance.State = state
		}
	}
}

// RefuseLaunches makes every launch in the pool fail with reason, as for a
// used up quota or missing capacity. An empty reason lets them through.
func (s *Server) RefuseLaunches(id, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refused[PoolName(id)] = reason
}

// Fail makes every API call answer SERVICE_UNAVAILABLE while on.
func (s *Server) Fail(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failing = on
}

// TokenLifetime sets how many seconds the access tokens handed out from now
// on live.
func (s *Server) TokenLifetime(seconds int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lifetime = seconds
}

// Subjects returns the tokens that were exchanged, in order.
func (s *Server) Subjects() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.subjects)
}

// Calls returns the calls that changed something, such as
// "resize np-a 1->2" and "removeNodes np-a 1".
func (s *Server) Calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func fullPoolName(name string) string { return "//kubernetes.origincloudapis.eu/" + name }

// pool returns the pool named, or nil. s.mu is held.
func (s *Server) pool(name string) *kubernetesv1beta1.NodePool {
	for _, pool := range s.pools {
		if pool.Name == name {
			return pool
		}
	}
	return nil
}

func (s *Server) launch(pool *kubernetesv1beta1.NodePool) {
	s.serial++
	zone := pool.Zone[strings.LastIndexByte(pool.Zone, '/')+1:]
	s.instances = append(s.instances, &computev1beta1.Instance{
		Name:         fmt.Sprintf("projects/%s/zones/%s/instances/i-%04d", Project, zone, s.serial),
		InstanceType: pool.InstanceType,
		State:        computev1beta1.Instance_RUNNING,
		Tags:         map[string]string{nodePoolTag: fullPoolName(pool.Name)},
	})
}

func (s *Server) launched(pool *kubernetesv1beta1.NodePool) int32 {
	var n int32
	for _, instance := range s.instances {
		if instance.Tags[nodePoolTag] == fullPoolName(pool.Name) {
			n++
		}
	}
	return n
}

// apiError is a refusal, in the API's form.
type apiError struct {
	status  int
	reason  string
	code    code.Code
	message string
}

func refuse(reason, format string, args ...any) *apiError {
	e := &apiError{reason: reason, message: fmt.Sprintf(format, args...)}
	switch reason {
	case "NOT_FOUND":
		e.status, e.code = http.StatusNotFound, code.Code_NOT_FOUND
	case "CONFLICT":
		e.status, e.code = http.StatusConflict, code.Code_FAILED_PRECONDITION
	case "UNAUTHORIZED":
		e.status, e.code = http.StatusUnauthorized, code.Code_UNAUTHENTICATED
	case "SERVICE_UNAVAILABLE":
		e.status, e.code = http.StatusServiceUnavailable, code.Code_UNAVAILABLE
	default:
		e.status, e.code = http.StatusBadRequest, code.Code_INVALID_ARGUMENT
	}
	return e
}

// ServeHTTP answers a call of the STS or of an API.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if r.URL.Path == "/v1/token" {
		s.exchange(w, r)
		return
	}
	message, refusal := s.route(r)
	if s.failing {
		message, refusal = nil, refuse("SERVICE_UNAVAILABLE", "unavailable")
	}
	w.Header().Set("Content-Type", "application/json")
	if refusal != nil {
		w.WriteHeader(refusal.status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
			"code": refusal.status, "status": refusal.code.String(), "message": refusal.message,
			"details": []any{map[string]any{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": refusal.reason}},
		}})
		return
	}
	body, err := protojson.Marshal(message)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(body)
}

func (s *Server) exchange(w http.ResponseWriter, r *http.Request) {
	subject := r.PostFormValue("subject_token")
	if subject == "" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"invalid_request"}`)
		return
	}
	s.subjects = append(s.subjects, subject)
	s.tokens++
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token": "access-" + strconv.Itoa(s.tokens), "token_type": "Bearer", "expires_in": s.lifetime,
	})
}

func (s *Server) route(r *http.Request) (proto.Message, *apiError) {
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer access-") {
		return nil, refuse("UNAUTHORIZED", "no access token")
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1beta1/")
	if !ok {
		return nil, refuse("NOT_FOUND", "no such path %s", r.URL.Path)
	}
	path, verb, _ := strings.Cut(path, ":")
	parts := strings.Split(path, "/")
	switch {
	case r.Method == http.MethodGet && path == Cluster+"/nodePools":
		return s.listPools(r), nil
	case r.Method == http.MethodGet && len(parts) == 2 && parts[0] == "instanceTypes":
		if t := s.types[parts[1]]; t != nil {
			return t, nil
		}
	case r.Method == http.MethodGet && len(parts) == 5 && parts[2] == "zones" && parts[4] == "instances":
		return s.listInstances(r, parts[0]+"/"+parts[1]+"/"+parts[2]+"/"+parts[3]+"/instances/"), nil
	case verb == "wait" && s.operations[path] != nil:
		return s.operations[path], nil
	case strings.HasPrefix(path, Cluster+"/nodePools/"):
		pool := s.pool(path)
		if pool == nil {
			break
		}
		switch {
		case r.Method == http.MethodGet && verb == "":
			return pool, nil
		case r.Method == http.MethodPost && verb == "resize":
			req := &kubernetesv1beta1.ResizeNodePoolRequest{}
			if err := read(r, req); err != nil {
				return nil, err
			}
			return s.resize(pool, req)
		case r.Method == http.MethodPost && verb == "removeNodes":
			req := &kubernetesv1beta1.RemoveNodesRequest{}
			if err := read(r, req); err != nil {
				return nil, err
			}
			return s.removeNodes(pool, req)
		}
	}
	return nil, refuse("NOT_FOUND", "%s %s is not found", r.Method, r.URL.Path)
}

func read(r *http.Request, into proto.Message) *apiError {
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = protojson.Unmarshal(body, into)
	}
	if err != nil {
		return refuse("BAD_REQUEST", "the body can't be read: %v", err)
	}
	return nil
}

// The lists answer a page of one, so that a caller that stops at the first
// page is caught.
func page(r *http.Request, n int) (from, to int, next string) {
	from, _ = strconv.Atoi(r.URL.Query().Get("pageToken"))
	to = min(from+1, n)
	if to < n {
		next = strconv.Itoa(to)
	}
	return min(from, n), to, next
}

func (s *Server) listPools(r *http.Request) proto.Message {
	from, to, next := page(r, len(s.pools))
	return &kubernetesv1beta1.ListNodePoolsResponse{NodePools: s.pools[from:to], NextPageToken: next}
}

func (s *Server) listInstances(r *http.Request, prefix string) proto.Message {
	var in []*computev1beta1.Instance
	for _, instance := range s.instances {
		if strings.HasPrefix(instance.Name, prefix) {
			in = append(in, instance)
		}
	}
	from, to, next := page(r, len(in))
	return &computev1beta1.ListInstancesResponse{Instances: in[from:to], NextPageToken: next}
}

func (s *Server) scalable(pool *kubernetesv1beta1.NodePool) *apiError {
	if pool.Upgrade != nil || pool.State == kubernetesv1beta1.NodePool_FAILED || pool.State == kubernetesv1beta1.NodePool_DELETING {
		return refuse("CONFLICT", "the node pool can't be scaled now")
	}
	return nil
}

func (s *Server) resize(pool *kubernetesv1beta1.NodePool, req *kubernetesv1beta1.ResizeNodePoolRequest) (proto.Message, *apiError) {
	if err := s.scalable(pool); err != nil {
		return nil, err
	}
	a := pool.Autoscaling
	switch {
	case a == nil:
		return nil, refuse("CONFLICT", "autoscaling is off")
	case req.ExpectedNodeCount != pool.NodeCount:
		return nil, refuse("CONFLICT", "the node pool has %d nodes, not %d", pool.NodeCount, req.ExpectedNodeCount)
	case req.NodeCount < a.MinNodeCount || req.NodeCount > a.MaxNodeCount:
		return nil, refuse("CONFLICT", "%d is outside %d to %d", req.NodeCount, a.MinNodeCount, a.MaxNodeCount)
	case req.NodeCount < pool.NodeCount && req.NodeCount < s.launched(pool):
		return nil, refuse("CONFLICT", "%d nodes are launched", s.launched(pool))
	}
	s.calls = append(s.calls, fmt.Sprintf("resize %s %d->%d", id(pool), pool.NodeCount, req.NodeCount))
	pool.NodeCount = req.NodeCount

	missing := pool.NodeCount - s.launched(pool)
	if reason := s.refused[pool.Name]; reason != "" && missing > 0 {
		pool.State, pool.StateReason = kubernetesv1beta1.NodePool_UPDATING, reason+"; trying again in 1m0s"
		return s.operation(&rpcstatus.Status{Code: int32(code.Code_FAILED_PRECONDITION), Message: "a node can't be launched: " + reason}), nil
	}
	for range max(0, missing) {
		s.launch(pool)
	}
	pool.State, pool.StateReason = kubernetesv1beta1.NodePool_RUNNING, ""
	return s.operation(nil), nil
}

func (s *Server) removeNodes(pool *kubernetesv1beta1.NodePool, req *kubernetesv1beta1.RemoveNodesRequest) (proto.Message, *apiError) {
	if err := s.scalable(pool); err != nil {
		return nil, err
	}
	var names []string
	for _, full := range req.Instances {
		name, ok := strings.CutPrefix(full, "//compute.origincloudapis.eu/")
		index := slices.IndexFunc(s.instances, func(i *computev1beta1.Instance) bool {
			return i.Name == name && i.Tags[nodePoolTag] == fullPoolName(pool.Name)
		})
		if !ok || index < 0 {
			return nil, refuse("BAD_REQUEST", "%s is not a node of the node pool", full)
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, refuse("BAD_REQUEST", "no instances")
	}
	count := pool.NodeCount - int32(len(names))
	if a := pool.Autoscaling; a != nil && count < a.MinNodeCount {
		return nil, refuse("CONFLICT", "%d is below the minimum of %d", count, a.MinNodeCount)
	}
	s.instances = slices.DeleteFunc(s.instances, func(i *computev1beta1.Instance) bool { return slices.Contains(names, i.Name) })
	pool.NodeCount = count
	s.calls = append(s.calls, fmt.Sprintf("removeNodes %s %d", id(pool), len(names)))
	return s.operation(nil), nil
}

func id(pool *kubernetesv1beta1.NodePool) string {
	return pool.Name[strings.LastIndexByte(pool.Name, '/')+1:]
}

// operation returns a done operation, which failed with failure if that is
// set. The API's operations are done later; a caller can't tell, as it waits.
func (s *Server) operation(failure *rpcstatus.Status) proto.Message {
	s.serial++
	op := &longrunningpb.Operation{
		Name: fmt.Sprintf("projects/%s/regions/%s/operations/op-%d", Project, Region, s.serial),
		Done: true,
	}
	if failure != nil {
		info, err := anypb.New(&errdetails.ErrorInfo{Reason: "FAILED_PRECONDITION"})
		if err == nil {
			failure.Details = []*anypb.Any{info}
		}
		op.Result = &longrunningpb.Operation_Error{Error: failure}
	} else {
		response, err := anypb.New(&kubernetesv1beta1.NodePool{})
		if err == nil {
			op.Result = &longrunningpb.Operation_Response{Response: response}
		}
	}
	s.operations[op.Name] = op
	return op
}
