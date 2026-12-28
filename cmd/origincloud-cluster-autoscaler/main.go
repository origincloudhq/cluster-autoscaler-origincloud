// Command origincloud-cluster-autoscaler serves the Cluster Autoscaler's
// externalgrpc CloudProvider contract for the node pools of one Origin Cloud
// Kubernetes cluster. It runs beside the autoscaler, in the same Pod.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.origincloud.eu/sdk/core"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/protos"
	"github.com/origincloudhq/cluster-autoscaler-origincloud/internal/provider"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// settings are the flags. None takes a credential's value.
type settings struct {
	cluster     string
	listen      string
	tokenFile   string
	apiEndpoint string
	tlsCert     string
	tlsKey      string
	tlsClientCA string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "origincloud-cluster-autoscaler:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string, output io.Writer) (*settings, error) {
	s := &settings{}
	fs := flag.NewFlagSet("origincloud-cluster-autoscaler", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&s.cluster, "cluster", "", "the cluster whose node pools are scaled, projects/{project}/regions/{region}/clusters/{cluster} (required)")
	fs.StringVar(&s.listen, "listen", "127.0.0.1:8086", "the address to serve gRPC on; one that isn't loopback needs the three --tls flags")
	fs.StringVar(&s.tokenFile, "federated-token-file", os.Getenv("ORIGINCLOUD_OIDC_TOKEN_FILE"), "the file holding the projected service account token to exchange at Origin Cloud's STS, read again at every exchange (default $ORIGINCLOUD_OIDC_TOKEN_FILE)")
	fs.StringVar(&s.apiEndpoint, "api-endpoint", "", "the base URL of every Origin Cloud API, for tests (default the public endpoints)")
	fs.StringVar(&s.tlsCert, "tls-cert-file", "", "the server's certificate")
	fs.StringVar(&s.tlsKey, "tls-key-file", "", "the server's key")
	fs.StringVar(&s.tlsClientCA, "tls-client-ca-file", "", "the CA the autoscaler's client certificate must be signed by")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if s.cluster == "" {
		return nil, errors.New("--cluster is required")
	}
	if s.tokenFile == "" {
		return nil, errors.New("--federated-token-file, or ORIGINCLOUD_OIDC_TOKEN_FILE, is required")
	}
	tlsFlags := 0
	for _, file := range []string{s.tlsCert, s.tlsKey, s.tlsClientCA} {
		if file != "" {
			tlsFlags++
		}
	}
	if tlsFlags != 0 && tlsFlags != 3 {
		return nil, errors.New("--tls-cert-file, --tls-key-file and --tls-client-ca-file go together")
	}
	host, _, err := net.SplitHostPort(s.listen)
	if err != nil {
		return nil, fmt.Errorf("--listen: %w", err)
	}
	if tlsFlags == 0 && !loopback(host) {
		return nil, fmt.Errorf("--listen %s isn't loopback, and whoever reaches it can remove nodes: set the three --tls flags, or listen on 127.0.0.1", s.listen)
	}
	return s, nil
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

// secureEndpoint reports whether a token may be sent to endpoint: over https,
// or over http to the loopback interface.
func secureEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http" && loopback(u.Hostname())
}

// newClient returns an API client that authenticates with the token in the
// file, exchanged at the STS, and nothing else: no static key or token of the
// SDK's is read, whatever the environment holds.
func newClient(ctx context.Context, s *settings, region string) (*core.Client, error) {
	sts := os.Getenv("ORIGINCLOUD_STS_ENDPOINT")
	for name, endpoint := range map[string]string{"ORIGINCLOUD_STS_ENDPOINT": sts, "--api-endpoint": s.apiEndpoint} {
		if endpoint != "" && !secureEndpoint(endpoint) {
			// The value isn't repeated: a URL can carry a password.
			return nil, fmt.Errorf("%s must be an https URL, or http to a loopback address: a token is sent there", name)
		}
	}
	token := core.FederatedFromFile(s.tokenFile)
	token.Endpoint = sts
	opts := []core.Option{
		core.WithCredentials(token),
		core.WithImpersonateServiceAccount(""),
		core.WithUserAgent("origincloud-cluster-autoscaler/" + version),
		core.WithRegion(region),
	}
	if s.apiEndpoint != "" {
		opts = append(opts, core.WithEndpoint(s.apiEndpoint))
	}
	return core.NewClient(ctx, opts...)
}

// serverCredentials returns the mutual TLS options, or none without the
// --tls flags.
func serverCredentials(s *settings) ([]grpc.ServerOption, error) {
	if s.tlsCert == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(s.tlsCert, s.tlsKey)
	if err != nil {
		return nil, fmt.Errorf("loading the server's certificate: %w", err)
	}
	pem, err := os.ReadFile(s.tlsClientCA)
	if err != nil {
		return nil, fmt.Errorf("reading the client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", s.tlsClientCA)
	}
	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}))}, nil
}

// run serves until ctx ends.
func run(ctx context.Context, args []string, output io.Writer) error {
	s, err := parseFlags(args, output)
	if err != nil {
		return err
	}
	cluster, err := provider.ParseCluster(s.cluster)
	if err != nil {
		return fmt.Errorf("--cluster: %w", err)
	}
	client, err := newClient(ctx, s, cluster.Region)
	if err != nil {
		return err
	}
	opts, err := serverCredentials(s)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(output, nil))

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.listen)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	p := provider.New(ctx, cluster, client, log)
	defer p.Wait()
	defer cancel()

	server := grpc.NewServer(opts...)
	protos.RegisterCloudProviderServer(server, p)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		force := time.AfterFunc(10*time.Second, server.Stop)
		defer force.Stop()
		server.GracefulStop()
	}()
	log.Info("serving", "version", version, "cluster", cluster.String(), "address", listener.Addr().String())
	err = server.Serve(listener)
	cancel()
	<-stopped
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
