package ccm

import (
	"context"
	"errors"
	"testing"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"github.com/manageit-org/manageit-kubernetes/internal/fakeapi"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	cpapi "k8s.io/cloud-provider/api"
)

const (
	clusterName = "test"
	privateNet  = "net1"
	privateSub  = "sub1"
)

type fixture struct {
	t     *testing.T
	api   *fakeapi.Server
	p     *Provider
	nodes []*v1.Node
}

// newFixture has two nodes with a private address each, on a private network
// that no router connects to the internet.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	api := fakeapi.New()
	t.Cleanup(api.Close)
	network := manageit.Network{ID: privateNet, Name: "private", Subnets: []manageit.Subnet{{ID: privateSub, CIDR: "192.168.0.0/24", IPVersion: 4}}}
	api.Networks = []manageit.Network{network}

	f := &fixture{t: t, api: api}
	for i, name := range []string{"node-a", "node-b"} {
		uuid := []string{"aaaaaaaa-0000-0000-0000-000000000001", "bbbbbbbb-0000-0000-0000-000000000002"}[i]
		private := []string{"192.168.0.10", "192.168.0.11"}[i]
		api.Servers = append(api.Servers, manageit.Server{
			ID: "srv-" + name, Name: name, Status: manageit.ServerActive, SystemUUID: uuid,
			Plan: &manageit.Plan{ID: 4, Name: "cloud 2xl"}, Region: &manageit.Region{ID: 1, Name: "ir1"},
			Networks: []manageit.Network{{ID: privateNet, Name: "private"}},
			Addresses: []manageit.ServerAddress{
				{Network: "public", Address: "10.0.0.5", Version: 4, Type: "fixed"},
				{Network: "public", Address: "203.0.113.200", Version: 4, Type: "floating"},
				{Network: "private", Address: private, Version: 4, Type: "fixed"},
			},
		})
		f.nodes = append(f.nodes, &v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1.NodeSpec{ProviderID: ProviderID(fakeapi.Project, "srv-"+name)},
			Status: v1.NodeStatus{
				NodeInfo:  v1.NodeSystemInfo{SystemUUID: uuid},
				Addresses: []v1.NodeAddress{{Type: v1.NodeInternalIP, Address: private}},
			},
		})
	}

	access := newAccess(t, api)
	f.p = New(access, Options{Budget: 3 * time.Second, StuckAfter: 40 * time.Millisecond})
	return f
}

// sharedNetworkOnly takes the nodes off the private network.
func (f *fixture) sharedNetworkOnly() {
	f.api.Networks = nil
	for i, node := range f.nodes {
		node.Status.Addresses[0].Address = []string{"10.0.0.5", "10.0.0.6"}[i]
	}
}

func (f *fixture) route() {
	f.api.Routers = []manageit.Router{{ID: "rtr1", ExternalGateway: true, Subnets: []manageit.Subnet{{ID: privateSub}}}}
}

func service(annotations map[string]string) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "web", UID: "11111111-2222-3333-4444-555555555555", Annotations: annotations},
		Spec: v1.ServiceSpec{
			Type:  v1.ServiceTypeLoadBalancer,
			Ports: []v1.ServicePort{{Protocol: v1.ProtocolTCP, Port: 80, NodePort: 30080}},
		},
	}
}

// ensure runs the reconciliation as the service controller does, keeping the
// Service's status.
func (f *fixture) ensure(svc *v1.Service) error {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		status, err := f.p.loadBalancers.EnsureLoadBalancer(ctx, clusterName, svc, f.nodes)
		var retry *cpapi.RetryError
		if errors.As(err, &retry) && ctx.Err() == nil {
			continue
		}
		if err == nil {
			svc.Status.LoadBalancer = *status
		}
		return err
	}
}

func (f *fixture) mustEnsure(svc *v1.Service) {
	f.t.Helper()
	if err := f.ensure(svc); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) only() manageit.LoadBalancer {
	f.t.Helper()
	f.api.Lock()
	defer f.api.Unlock()
	if len(f.api.LBs) != 1 {
		f.t.Fatalf("%d load balancers", len(f.api.LBs))
	}
	return *f.api.LBs[0]
}

func (f *fixture) count() int {
	f.api.Lock()
	defer f.api.Unlock()
	return len(f.api.LBs)
}

// writes counts the requests that change something.
func (f *fixture) writes() int {
	return f.api.Count("POST", "/") + f.api.Count("DELETE", "/") + f.api.Count("PATCH", "/") + f.api.Count("PUT", "/")
}

func members(pool manageit.Pool) map[string]int {
	found := map[string]int{}
	for _, m := range pool.Members {
		found[m.Address] = m.ProtocolPort
	}
	return found
}

func newAccess(t *testing.T, api *fakeapi.Server) *cloud.Cloud {
	t.Helper()
	access, err := cloud.New(cloud.Config{
		Token: fakeapi.Token, Project: fakeapi.Project, BaseURL: api.URL,
		RequestsPerMinute: -1, PollInterval: time.Millisecond,
		Options: []manageit.Option{manageit.WithRetryPolicy(manageit.RetryPolicy{BaseDelay: time.Millisecond, MaxAttempts: 2})},
	})
	if err != nil {
		t.Fatal(err)
	}
	return access
}
