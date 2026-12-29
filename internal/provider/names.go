package provider

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	// providerIDScheme starts every node's provider ID, as Origin Cloud's
	// cloud controller manager sets it.
	providerIDScheme = "origincloud://"
	// placeholderPrefix starts the ID of a node that is asked for and has no
	// instance yet. No provider ID starts with it: an instance's name starts
	// with "projects/".
	placeholderPrefix = providerIDScheme + "placeholder/"

	computeHost    = "//compute.origincloudapis.eu/"
	kubernetesHost = "//kubernetes.origincloudapis.eu/"
)

// Cluster names the cluster whose node pools are served.
type Cluster struct {
	Project string
	Region  string
	ID      string
}

// ParseCluster parses a cluster's name,
// `projects/{project}/regions/{region}/clusters/{cluster}`, with or without
// the host its full name starts with.
func ParseCluster(name string) (Cluster, error) {
	parts := strings.Split(strings.TrimPrefix(name, kubernetesHost), "/")
	if len(parts) != 6 || parts[0] != "projects" || parts[2] != "regions" || parts[4] != "clusters" ||
		parts[1] == "" || parts[3] == "" || parts[5] == "" {
		return Cluster{}, fmt.Errorf("%q is not projects/{project}/regions/{region}/clusters/{cluster}", name)
	}
	return Cluster{Project: parts[1], Region: parts[3], ID: parts[5]}, nil
}

// String returns the cluster's relative name.
func (c Cluster) String() string {
	return "projects/" + c.Project + "/regions/" + c.Region + "/clusters/" + c.ID
}

// lastSegment returns what a name ends in after its last `/`.
func lastSegment(name string) string {
	return name[strings.LastIndexByte(name, '/')+1:]
}

// providerIDOf returns the provider ID of a node whose instance is named by
// its full name.
func providerIDOf(instance string) string {
	return providerIDScheme + strings.TrimPrefix(instance, computeHost)
}

// placeholderID returns the ID of the i-th node a pool is short of. The
// epoch changes when placeholders are given up, so that a later attempt's
// are new to the autoscaler.
func placeholderID(poolID string, epoch, i int) string {
	return placeholderPrefix + poolID + "/" + strconv.Itoa(epoch) + "-" + strconv.Itoa(i)
}

func parsePlaceholderID(id string) (poolID string, epoch, i int, err error) {
	rest, ok := strings.CutPrefix(id, placeholderPrefix)
	if ok {
		var slot string
		if poolID, slot, ok = strings.Cut(rest, "/"); ok {
			e, n, found := strings.Cut(slot, "-")
			epoch, err = strconv.Atoi(e)
			if found && err == nil {
				if i, err = strconv.Atoi(n); err == nil {
					return poolID, epoch, i, nil
				}
			}
		}
	}
	return "", 0, 0, errors.New("not a placeholder ID")
}
