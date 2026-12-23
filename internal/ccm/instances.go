package ccm

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	v1 "k8s.io/api/core/v1"
	cloudprovider "k8s.io/cloud-provider"
)

// How old the shared server list may be.
const serverListAge = 30 * time.Second

var errUnknownNode = errors.New("no server of the project matches the node")

type instances struct{ cloud *cloud.Cloud }

var _ cloudprovider.InstancesV2 = (*instances)(nil)

// ProviderID is what a node's spec.providerID holds. It names the project, so
// that a controller set up for another one can tell it is not its node.
func ProviderID(project, server string) string {
	return ProviderName + "://" + project + "/" + server
}

func (i *instances) parse(providerID string) (string, error) {
	rest, ok := strings.CutPrefix(providerID, ProviderName+"://")
	project, server, both := strings.Cut(rest, "/")
	if !ok || !both || !cloud.ValidID(project) || !cloud.ValidID(server) {
		return "", fmt.Errorf("provider ID %q is not %s://<project>/<server>", providerID, ProviderName)
	}
	if project != i.cloud.Project {
		return "", fmt.Errorf("provider ID %q belongs to another project than the configured %s", providerID, i.cloud.Project)
	}
	return server, nil
}

// find returns the node's server. A nil server with a nil error means that the
// API positively said that the server of the node's provider ID does not exist;
// nothing else does.
func (i *instances) find(ctx context.Context, node *v1.Node) (*manageit.Server, error) {
	if node.Spec.ProviderID != "" {
		id, err := i.parse(node.Spec.ProviderID)
		if err != nil {
			return nil, err
		}
		servers, err := i.cloud.Servers(ctx, time.Now().Add(-serverListAge))
		if err != nil {
			return nil, err
		}
		for _, server := range servers {
			if server.ID == id {
				return &server, nil
			}
		}
		server, err := i.cloud.API.Servers.Get(ctx, i.cloud.Project, id)
		if !manageit.IsNotFound(err) {
			return server, err
		}
		// A project that cannot be read answers 404 for everything in it.
		if err := i.cloud.Verify(ctx); err != nil {
			return nil, err
		}
		return nil, nil
	}

	uuid := node.Status.NodeInfo.SystemUUID
	for _, notBefore := range []time.Time{time.Now().Add(-serverListAge), time.Now().Add(-5 * time.Second)} {
		servers, err := i.cloud.Servers(ctx, notBefore)
		if err != nil {
			return nil, err
		}
		var found []manageit.Server
		for _, server := range servers {
			// The name counts only for a node that reports no UUID: matching a
			// foreign machine by name would tie the node to a stranger for good.
			if (uuid != "" && strings.EqualFold(server.SystemUUID, uuid)) || (uuid == "" && server.Name == node.Name) {
				found = append(found, server)
			}
		}
		if len(found) == 1 {
			return &found[0], nil
		}
	}
	return nil, fmt.Errorf("%w: node %s, system UUID %q", errUnknownNode, node.Name, uuid)
}

// InstanceExists reports whether the node's server still exists. Every doubt is
// an error, because "no" makes Kubernetes delete the node.
func (i *instances) InstanceExists(ctx context.Context, node *v1.Node) (bool, error) {
	server, err := i.find(ctx, node)
	if err != nil {
		return false, err
	}
	return server != nil, nil
}

// InstanceShutdown reports whether the node's server is powered off.
func (i *instances) InstanceShutdown(ctx context.Context, node *v1.Node) (bool, error) {
	server, err := i.find(ctx, node)
	if err != nil {
		return false, err
	}
	if server == nil {
		return false, cloudprovider.InstanceNotFound
	}
	switch server.Status {
	case manageit.ServerShutoff, manageit.ServerShelved, manageit.ServerShelvedOffloaded:
		return true, nil
	}
	return false, nil
}

// InstanceMetadata describes the node's server.
func (i *instances) InstanceMetadata(ctx context.Context, node *v1.Node) (*cloudprovider.InstanceMetadata, error) {
	server, err := i.find(ctx, node)
	if err != nil {
		return nil, err
	}
	if server == nil {
		return nil, cloudprovider.InstanceNotFound
	}
	metadata := &cloudprovider.InstanceMetadata{
		ProviderID:    ProviderID(i.cloud.Project, server.ID),
		NodeAddresses: nodeAddresses(server),
	}
	if server.Plan != nil {
		metadata.InstanceType = labelValue(server.Plan.Name, "plan-"+strconv.Itoa(server.Plan.ID))
	}
	if server.Region != nil {
		metadata.Region = labelValue(server.Region.Name, "region-"+strconv.Itoa(server.Region.ID))
	}
	return metadata, nil
}

// nodeAddresses lists the addresses of private networks first, so that they are
// the ones the cluster talks over.
func nodeAddresses(server *manageit.Server) []v1.NodeAddress {
	own := map[string]bool{}
	for _, network := range server.Networks {
		// By address too: a renamed network keeps its old name on addresses.
		own[network.Name], own[network.IPAddress] = true, true
	}
	ordered := slices.Clone(server.Addresses)
	slices.SortStableFunc(ordered, func(a, b manageit.ServerAddress) int {
		rank := func(address manageit.ServerAddress) int {
			switch {
			case own[address.Network] || own[address.Address]:
				return 0
			case address.Version == 4:
				return 1
			}
			return 2
		}
		return rank(a) - rank(b)
	})
	var addresses []v1.NodeAddress
	for _, address := range ordered {
		ip, err := netip.ParseAddr(address.Address)
		if err != nil {
			continue
		}
		kind := v1.NodeInternalIP
		if address.Type == "floating" || (ip.Is6() && !ip.IsPrivate()) {
			kind = v1.NodeExternalIP
		}
		entry := v1.NodeAddress{Type: kind, Address: ip.String()}
		if !slices.Contains(addresses, entry) {
			addresses = append(addresses, entry)
		}
	}
	return addresses
}

var notLabel = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

func labelValue(name, fallback string) string {
	value := notLabel.ReplaceAllString(name, "-")
	if len(value) > 63 {
		value = value[:63]
	}
	if value = strings.Trim(value, "._-"); value == "" {
		return fallback
	}
	return value
}
