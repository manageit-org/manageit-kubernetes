package ccm

import (
	"context"
	"testing"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/fakeapi"
	v1 "k8s.io/api/core/v1"
)

func TestMetadata(t *testing.T) {
	f := newFixture(t)
	for name, change := range map[string]func(*v1.Node){
		"by provider ID": func(*v1.Node) {},
		"by system UUID": func(n *v1.Node) { n.Spec.ProviderID, n.Name = "", "renamed" },
		"by name, with no UUID": func(n *v1.Node) {
			n.Spec.ProviderID, n.Status.NodeInfo.SystemUUID = "", ""
		},
	} {
		t.Run(name, func(t *testing.T) {
			node := f.nodes[0].DeepCopy()
			change(node)
			got, err := f.p.instances.InstanceMetadata(context.Background(), node)
			if err != nil {
				t.Fatal(err)
			}
			if got.ProviderID != "manageit://01project/srv-node-a" || got.InstanceType != "cloud-2xl" || got.Region != "ir1" {
				t.Fatal(got)
			}
			want := []v1.NodeAddress{
				{Type: v1.NodeInternalIP, Address: "192.168.0.10"},
				{Type: v1.NodeInternalIP, Address: "10.0.0.5"},
				{Type: v1.NodeExternalIP, Address: "203.0.113.200"},
			}
			if len(got.NodeAddresses) != 3 || got.NodeAddresses[0] != want[0] || got.NodeAddresses[1] != want[1] || got.NodeAddresses[2] != want[2] {
				t.Fatal(got.NodeAddresses)
			}
		})
	}

	t.Run("a stranger with a familiar name", func(t *testing.T) {
		node := f.nodes[0].DeepCopy()
		node.Spec.ProviderID, node.Status.NodeInfo.SystemUUID = "", "cccccccc-0000-0000-0000-000000000003"
		if got, err := f.p.instances.InstanceMetadata(context.Background(), node); err == nil {
			t.Fatal(got)
		}
	})
}

// A "no" deletes the node from the cluster.
func TestInstanceExists(t *testing.T) {
	ctx := context.Background()
	gone := func(f *fixture) { f.api.Servers = f.api.Servers[1:] }

	t.Run("there", func(t *testing.T) {
		f := newFixture(t)
		if ok, err := f.p.instances.InstanceExists(ctx, f.nodes[0]); !ok || err != nil {
			t.Fatal(ok, err)
		}
	})
	t.Run("deleted", func(t *testing.T) {
		f := newFixture(t)
		gone(f)
		if ok, err := f.p.instances.InstanceExists(ctx, f.nodes[0]); ok || err != nil {
			t.Fatal(ok, err)
		}
	})

	doubts := map[string]func(*fixture, *v1.Node){
		"no provider ID and no match": func(f *fixture, n *v1.Node) { gone(f); n.Spec.ProviderID = "" },
		"another project":             func(f *fixture, n *v1.Node) { n.Spec.ProviderID = "manageit://other/srv-node-a" },
		"another provider":            func(f *fixture, n *v1.Node) { n.Spec.ProviderID = "kind://x/y" },
		"the list fails": func(f *fixture, n *v1.Node) {
			f.api.Faults = []*fakeapi.Fault{{Match: "GET /servers", Status: 500, Times: 10}}
		},
		"the token is refused": func(f *fixture, n *v1.Node) {
			f.api.Faults = []*fakeapi.Fault{{Match: "GET /servers", Status: 401, Times: 10}}
		},
		"the project cannot be read": func(f *fixture, n *v1.Node) {
			gone(f)
			f.api.Faults = []*fakeapi.Fault{{Match: "GET /projects/" + fakeapi.Project, Status: 404, Times: 10}}
		},
		"an empty list and a failing lookup": func(f *fixture, n *v1.Node) {
			f.api.Servers = []manageit.Server{}
			f.api.Faults = []*fakeapi.Fault{{Match: "GET /servers/srv-node-a", Status: 503, Times: 10}}
		},
	}
	for name, arrange := range doubts {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			node := f.nodes[0].DeepCopy()
			arrange(f, node)
			if ok, err := f.p.instances.InstanceExists(ctx, node); err == nil {
				t.Fatalf("answered %v without being sure", ok)
			}
		})
	}
}

func TestInstanceShutdown(t *testing.T) {
	f := newFixture(t)
	f.api.Servers[0].Status = manageit.ServerShutoff
	f.api.Servers[1].Status = manageit.ServerPaused
	for i, want := range []bool{true, false} {
		if got, err := f.p.instances.InstanceShutdown(context.Background(), f.nodes[i]); got != want || err != nil {
			t.Fatal(i, got, err)
		}
	}
}
