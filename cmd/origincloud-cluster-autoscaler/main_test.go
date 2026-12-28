package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	kubernetesv1beta1 "go.origincloud.eu/sdk/kubernetes/v1beta1"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/fakeapi"
)

func TestParseFlags(t *testing.T) {
	t.Setenv("ORIGINCLOUD_OIDC_TOKEN_FILE", "")
	base := []string{"--cluster", fakeapi.Cluster, "--federated-token-file", "/token"}
	s, err := parseFlags(base, io.Discard)
	if err != nil || s.listen != "127.0.0.1:8086" {
		t.Fatalf("defaults: %+v, %v", s, err)
	}
	for name, args := range map[string][]string{
		"no cluster":           {"--federated-token-file", "/token"},
		"no token file":        {"--cluster", fakeapi.Cluster},
		"all interfaces":       append(slices.Clone(base), "--listen", ":8086"),
		"another address":      append(slices.Clone(base), "--listen", "10.0.0.1:8086"),
		"half of the TLS":      append(slices.Clone(base), "--tls-cert-file", "c"),
		"an argument too many": append(slices.Clone(base), "extra"),
	} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := parseFlags(append(slices.Clone(base), "--listen", "0.0.0.0:8086",
		"--tls-cert-file", "c", "--tls-key-file", "k", "--tls-client-ca-file", "a"), io.Discard); err != nil {
		t.Errorf("all interfaces with mutual TLS: %v", err)
	}
}

func TestTheSignInReadsTheTokenFileAgainAndNothingElse(t *testing.T) {
	fake := fakeapi.New()
	defer fake.Close()
	fake.AddPool("np-a", &kubernetesv1beta1.NodePool{})
	// Each access token is expired as soon as it is handed out.
	fake.TokenLifetime(1)
	t.Setenv("ORIGINCLOUD_STS_ENDPOINT", fake.URL)
	// A static key in the environment isn't used.
	t.Setenv("ORIGINCLOUD_ACCESS_TOKEN", "static")

	file := filepath.Join(t.TempDir(), "token")
	client, err := newClient(t.Context(), &settings{tokenFile: file, apiEndpoint: fake.URL}, fakeapi.Region)
	if err != nil {
		t.Fatal(err)
	}
	pools := kubernetesv1beta1.NewNodePoolClient(client)
	for _, token := range []string{"first-token", "renewed-token"} {
		if err := os.WriteFile(file, []byte(token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := pools.GetNodePool(t.Context(), &kubernetesv1beta1.GetNodePoolRequest{Name: fakeapi.PoolName("np-a")}); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := fake.Subjects(), []string{"first-token", "renewed-token"}; !slices.Equal(got, want) {
		t.Fatalf("exchanged %q, want %q", got, want)
	}
}

func TestATokenIsSentOnlyWhereItIsSafe(t *testing.T) {
	for _, s := range []*settings{{tokenFile: "t", apiEndpoint: "http://example.com"}, {tokenFile: "t"}} {
		if s.apiEndpoint == "" {
			t.Setenv("ORIGINCLOUD_STS_ENDPOINT", "http://user:secret@example.com")
		}
		_, err := newClient(t.Context(), s, fakeapi.Region)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("newClient(%+v) = %v", s, err)
		}
	}
}

func TestRunRefusesABadCluster(t *testing.T) {
	var out bytes.Buffer
	err := run(t.Context(), []string{"--cluster", "nope", "--federated-token-file", "/token"}, &out)
	if err == nil || !strings.Contains(err.Error(), "--cluster") {
		t.Fatalf("run = %v", err)
	}
}
