package ccm

import (
	"context"
	"errors"
	cpapi "k8s.io/cloud-provider/api"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/fakeapi"
	v1 "k8s.io/api/core/v1"
)

func TestPublicLoadBalancer(t *testing.T) {
	f := newFixture(t)
	f.sharedNetworkOnly()
	svc := service(nil)
	f.mustEnsure(svc)

	lb := f.only()
	if f.api.Subnets[lb.ID] != "" || lb.Flavor.Name != "small" {
		t.Fatal("subnet", f.api.Subnets[lb.ID], "plan", lb.Flavor.Name)
	}
	if len(svc.Status.LoadBalancer.Ingress) != 1 || svc.Status.LoadBalancer.Ingress[0].IP != lb.FloatingIPs[0].Address {
		t.Fatal(svc.Status.LoadBalancer.Ingress)
	}
	if got := members(lb.Pools[0]); !maps.Equal(got, map[string]int{"10.0.0.5": 30080, "10.0.0.6": 30080}) {
		t.Fatal(got)
	}
	if lb.Pools[0].HealthMonitor.Type != "TCP" || lb.Listeners[0].ProtocolPort != 80 {
		t.Fatal(lb.Pools[0].HealthMonitor, lb.Listeners[0])
	}
	// Everything is ordered in one request, and marked before the address is
	// given out.
	if n := f.writes(); n != 2 {
		t.Fatalf("%d writes", n)
	}
	f.mustEnsure(svc)
	if n := f.writes(); n != 2 {
		t.Fatalf("an unchanged service caused %d writes", n-2)
	}
}

func TestPrivateNodes(t *testing.T) {
	t.Run("without a router the address stays on the shared network", func(t *testing.T) {
		f := newFixture(t)
		svc := service(nil)
		f.mustEnsure(svc)
		lb := f.only()
		if f.api.Subnets[lb.ID] != "" || f.api.MemberSubnets["192.168.0.10"] != privateSub {
			t.Fatal(f.api.Subnets[lb.ID], f.api.MemberSubnets)
		}
		if len(lb.Listeners) != 1 || lb.Listeners[0].DefaultPoolID != lb.Pools[0].ID || len(lb.Pools[0].Members) != 2 || lb.Pools[0].HealthMonitor == nil {
			t.Fatal(lb.Listeners, lb.Pools)
		}
	})

	t.Run("with a router it goes on the nodes' subnet", func(t *testing.T) {
		f := newFixture(t)
		f.route()
		f.mustEnsure(service(nil))
		if f.api.Subnets[f.only().ID] != privateSub || f.writes() != 2 {
			t.Fatal(f.api.Subnets, f.writes())
		}
	})

	t.Run("a named subnet without a router cannot be public", func(t *testing.T) {
		f := newFixture(t)
		err := f.ensure(service(map[string]string{AnnotationSubnet: privateSub}))
		if err == nil || f.count() != 0 {
			t.Fatal(err, f.count())
		}
	})
}

func TestInternalLoadBalancer(t *testing.T) {
	f := newFixture(t)
	svc := service(map[string]string{AnnotationInternal: "true"})
	f.mustEnsure(svc)
	lb := f.only()
	if len(lb.FloatingIPs) != 0 || f.api.Subnets[lb.ID] != privateSub || svc.Status.LoadBalancer.Ingress[0].IP != lb.VIPAddress {
		t.Fatal(lb.FloatingIPs, f.api.Subnets, svc.Status.LoadBalancer.Ingress)
	}

	t.Run("never on the shared network", func(t *testing.T) {
		f := newFixture(t)
		f.sharedNetworkOnly()
		if err := f.ensure(service(map[string]string{AnnotationInternal: "true"})); err == nil || f.count() != 0 {
			t.Fatal(err, f.count())
		}
	})

	t.Run("made public, it is refused", func(t *testing.T) {
		delete(svc.Annotations, AnnotationInternal)
		wantRecreate(t, f, f.ensure(svc), lb.ID)
	})
}

func TestUpdates(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	id := f.only().ID

	check := func(t *testing.T, ports map[int]string, want map[string]int) {
		t.Helper()
		lb := f.only()
		if lb.ID != id {
			t.Fatal("the load balancer was replaced")
		}
		got := map[int]string{}
		for _, listener := range lb.Listeners {
			for _, pool := range lb.Pools {
				if pool.ID == listener.DefaultPoolID {
					got[listener.ProtocolPort] = pool.Protocol
					if m := members(pool); !maps.Equal(m, want) || pool.HealthMonitor == nil {
						t.Fatal(m, pool.HealthMonitor)
					}
				}
			}
		}
		if !maps.Equal(got, ports) || len(lb.Pools) != len(ports) {
			t.Fatal(got, len(lb.Pools))
		}
	}

	f.nodes = f.nodes[1:]
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, svc, f.nodes); err != nil {
		t.Fatal(err)
	}
	check(t, map[int]string{80: "TCP"}, map[string]int{"192.168.0.11": 30080})

	svc.Spec.Ports = []v1.ServicePort{{Port: 443, NodePort: 30443}}
	f.mustEnsure(svc)
	check(t, map[int]string{443: "TCP"}, map[string]int{"192.168.0.11": 30443})

	svc.Spec.Ports[0].NodePort = 30444
	svc.Annotations = map[string]string{AnnotationProxyProtocol: "v2", AnnotationAlgorithm: "least-connections"}
	f.mustEnsure(svc)
	check(t, map[int]string{443: "PROXYV2"}, map[string]int{"192.168.0.11": 30444})
	if f.only().Pools[0].Algorithm != "LEAST_CONNECTIONS" || *svc.Status.LoadBalancer.Ingress[0].IPMode != v1.LoadBalancerIPModeProxy {
		t.Fatal(f.only().Pools[0].Algorithm, svc.Status.LoadBalancer.Ingress)
	}

	svc.Spec.Ports = append(svc.Spec.Ports, v1.ServicePort{Protocol: v1.ProtocolUDP, Port: 53, NodePort: 30053})
	svc.Annotations = nil
	f.mustEnsure(svc)
	udp := f.only()
	if len(udp.Listeners) != 2 || len(udp.Pools) != 2 {
		t.Fatal(udp.Listeners, udp.Pools)
	}
}

func TestForeignThingsAreLeftAlone(t *testing.T) {
	t.Run("a listener someone added", func(t *testing.T) {
		f := newFixture(t)
		svc := service(nil)
		f.mustEnsure(svc)
		f.api.Lock()
		f.api.LBs[0].Listeners = append(f.api.LBs[0].Listeners, manageit.Listener{ID: "mine", Name: "by-hand", Protocol: "TCP", ProtocolPort: 8080})
		f.api.Unlock()
		f.mustEnsure(svc)
		if len(f.only().Listeners) != 2 {
			t.Fatal(f.only().Listeners)
		}
		svc.Spec.Ports = append(svc.Spec.Ports, v1.ServicePort{Port: 8080, NodePort: 30081})
		if err := f.ensure(svc); err == nil || !strings.Contains(err.Error(), "did not make") {
			t.Fatal(err)
		}
	})

	t.Run("other load balancers on delete", func(t *testing.T) {
		f := newFixture(t)
		f.api.LBs = []*manageit.LoadBalancer{{ID: "other", Name: "shop", Description: "uid=someone cluster=test", ProvisioningStatus: manageit.LoadBalancerActive}}
		svc := service(nil)
		f.mustEnsure(svc)
		if err := f.p.loadBalancers.EnsureLoadBalancerDeleted(context.Background(), clusterName, svc); err != nil {
			t.Fatal(err)
		}
		if f.only().ID != "other" {
			t.Fatal("deleted a load balancer that was not ours")
		}
	})
}

func TestOwnershipSurvivesEdits(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	for name, edit := range map[string]func(*manageit.LoadBalancer){
		"description rewritten": func(lb *manageit.LoadBalancer) { lb.Description = "our web shop" },
		"renamed":               func(lb *manageit.LoadBalancer) { lb.Name = "web shop" },
	} {
		t.Run(name, func(t *testing.T) {
			f.api.Lock()
			before := *f.api.LBs[0]
			edit(f.api.LBs[0])
			f.api.Unlock()
			_, exists, err := f.p.loadBalancers.GetLoadBalancer(context.Background(), clusterName, svc)
			if err != nil || !exists {
				t.Fatal("not recognised", err)
			}
			f.api.Lock()
			f.api.LBs[0].Name, f.api.LBs[0].Description = before.Name, before.Description
			f.api.Unlock()
		})
	}
}

func TestPublicAddress(t *testing.T) {
	t.Run("taken away by the customer, the load balancer stays", func(t *testing.T) {
		f := newFixture(t)
		svc := service(nil)
		f.mustEnsure(svc)
		id := f.only().ID
		f.api.Lock()
		f.api.LBs[0].FloatingIPs = []manageit.FloatingIP{}
		f.api.Unlock()
		time.Sleep(50 * time.Millisecond)
		if err := f.ensure(svc); err == nil {
			t.Fatal("expected an error")
		}
		if f.only().ID != id {
			t.Fatal("a load balancer that served was deleted")
		}
	})

	t.Run("never allocated, the load balancer is made again", func(t *testing.T) {
		f := newFixture(t)
		f.api.NoPublicIP = 1
		svc := service(nil)
		if err := f.ensure(svc); err == nil {
			t.Fatal("expected the quota error")
		}
		time.Sleep(50 * time.Millisecond)
		f.mustEnsure(svc)
		if len(svc.Status.LoadBalancer.Ingress) != 1 || f.count() != 1 {
			t.Fatal(svc.Status.LoadBalancer.Ingress, f.count())
		}
	})

	t.Run("and only a few times", func(t *testing.T) {
		f := newFixture(t)
		f.api.NoPublicIP = 100
		svc := service(nil)
		for range 10 {
			if err := f.ensure(svc); err == nil {
				t.Fatal("expected an error")
			}
			time.Sleep(50 * time.Millisecond)
		}
		if n := f.api.Count("DELETE", "/load-balancers/"); n != maxRecreates {
			t.Fatalf("deleted %d times", n)
		}
	})
}

func TestLostAnswerOnCreate(t *testing.T) {
	f := newFixture(t)
	f.sharedNetworkOnly()
	f.api.Faults = []*fakeapi.Fault{{Match: "POST /load-balancers", Lose: true}}
	f.mustEnsure(service(nil))
	f.only()
}

func TestDelete(t *testing.T) {
	f := newFixture(t)
	f.sharedNetworkOnly()
	svc := service(nil)
	ctx := context.Background()
	f.mustEnsure(svc)

	f.api.Lock()
	f.api.LBs[0].ProvisioningStatus = manageit.LoadBalancerPendingUpdate
	f.api.Unlock()
	err := f.p.loadBalancers.EnsureLoadBalancerDeleted(ctx, clusterName, svc)
	if err == nil || f.count() != 1 {
		t.Fatal("a busy load balancer cannot be deleted", err)
	}

	f.api.Lock()
	f.api.LBs[0].ProvisioningStatus = manageit.LoadBalancerActive
	f.api.Unlock()
	for range 2 {
		if err := f.p.loadBalancers.EnsureLoadBalancerDeleted(ctx, clusterName, svc); err != nil {
			t.Fatal(err)
		}
	}
	if f.count() != 0 {
		t.Fatal("not deleted")
	}

	t.Run("an update never creates one", func(t *testing.T) {
		if err := f.p.loadBalancers.UpdateLoadBalancer(ctx, clusterName, svc, f.nodes); err != nil || f.count() != 0 {
			t.Fatal(err, f.count())
		}
	})
}

func TestRefused(t *testing.T) {
	tests := map[string]func(*v1.Service){
		"source ranges": func(s *v1.Service) { s.Spec.LoadBalancerSourceRanges = []string{"192.0.2.0/24"} },
		"source ranges annotation": func(s *v1.Service) {
			s.Annotations = map[string]string{v1.AnnotationLoadBalancerSourceRangesKey: "192.0.2.0/24"}
		},
		"a chosen address":   func(s *v1.Service) { s.Spec.LoadBalancerIP = "192.0.2.1" },
		"a misspelt setting": func(s *v1.Service) { s.Annotations = map[string]string{annotationPrefix + "internal": "true"} },
		"a bad value":        func(s *v1.Service) { s.Annotations = map[string]string{AnnotationInternal: "yes"} },
		"SCTP":               func(s *v1.Service) { s.Spec.Ports[0].Protocol = v1.ProtocolSCTP },
		"IPv6 only":          func(s *v1.Service) { s.Spec.IPFamilies = []v1.IPFamily{v1.IPv6Protocol} },
		"local UDP": func(s *v1.Service) {
			s.Spec.ExternalTrafficPolicy = v1.ServiceExternalTrafficPolicyLocal
			s.Spec.Ports[0].Protocol = v1.ProtocolUDP
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			change(svc)
			if err := f.ensure(svc); err == nil || f.writes() != 0 {
				t.Fatal(err, f.writes())
			}
		})
	}
	open := service(nil)
	open.Spec.LoadBalancerSourceRanges = []string{"0.0.0.0/0"}
	if _, err := parse(open); err != nil {
		t.Fatal(err)
	}
}

// The account's request limit is small: a change must not cost much.
func TestRequestCount(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	svc.Spec.Ports = []v1.ServicePort{{Port: 80, NodePort: 30080}, {Port: 443, NodePort: 30443}, {Port: 8443, NodePort: 30444}}
	f.mustEnsure(svc)
	before := len(f.api.Log)
	f.mustEnsure(svc)
	if n := len(f.api.Log) - before; n > 2 {
		t.Fatalf("%d requests to find nothing to do: %v", n, f.api.Log[before:])
	}
	t.Logf("creating three ports for two nodes on a private network took %d requests", before)
}

func TestNothingIsRemovedOnDoubt(t *testing.T) {
	f := newFixture(t)
	f.sharedNetworkOnly()
	svc := service(nil)
	f.mustEnsure(svc)
	before := f.writes()

	t.Run("another order of nodes", func(t *testing.T) {
		f.nodes[0], f.nodes[1] = f.nodes[1], f.nodes[0]
		f.mustEnsure(svc)
	})
	t.Run("the list fails", func(t *testing.T) {
		f.api.Faults = []*fakeapi.Fault{{Match: "GET /load-balancers", Status: 500, Times: 10}}
		if err := f.ensure(svc); err == nil {
			t.Fatal("expected an error")
		}
		f.api.Faults = nil
	})
	t.Run("no nodes", func(t *testing.T) {
		nodes := f.nodes
		f.nodes = nil
		_ = f.ensure(svc)
		f.nodes = nodes
		if got := members(f.only().Pools[0]); len(got) != 2 {
			t.Fatal("the members were removed:", got)
		}
	})
	if f.writes() != before {
		t.Fatal(f.api.Log)
	}
}

func TestDuplicates(t *testing.T) {
	f := newFixture(t)
	f.sharedNetworkOnly()
	svc := service(nil)
	f.mustEnsure(svc)
	f.api.Lock()
	second := *f.api.LBs[0]
	second.ID, second.CreatedAt, second.FloatingIPs = "newer", second.CreatedAt.Add(time.Hour), []manageit.FloatingIP{}
	// As a second order leaves it: never given out.
	second.Description = strings.Replace(second.Description, "served=true", "served=false", 1)
	f.api.LBs = append(f.api.LBs, &second)
	f.api.Unlock()
	address := svc.Status.LoadBalancer.Ingress[0].IP
	f.mustEnsure(svc)
	if f.only().ID == "newer" || svc.Status.LoadBalancer.Ingress[0].IP != address {
		t.Fatal("kept the wrong one", f.only().ID)
	}
}

// Deleting a load balancer releases its address for good.
func TestUnusableChangeDeletesNothing(t *testing.T) {
	changes := map[string]map[string]string{
		"a subnet without a router": {AnnotationSubnet: privateSub},
		"an unknown subnet":         {AnnotationSubnet: "nope"},
	}
	for name, annotations := range changes {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			f.mustEnsure(svc)
			id := f.only().ID
			svc.Annotations = annotations
			if err := f.ensure(svc); err == nil {
				t.Fatal("expected an error")
			}
			if f.only().ID != id || f.api.Count("DELETE", "/load-balancers/") != 0 {
				t.Fatal("deleted", f.api.Log)
			}
		})
	}
	t.Run("internal with no private network", func(t *testing.T) {
		f := newFixture(t)
		f.sharedNetworkOnly()
		svc := service(nil)
		f.mustEnsure(svc)
		svc.Annotations = map[string]string{AnnotationInternal: "true"}
		if err := f.ensure(svc); err == nil || f.api.Count("DELETE", "/load-balancers/") != 0 {
			t.Fatal(err, f.api.Log)
		}
	})
}

func TestNodeUpdateKeepsMembersOfAChangedService(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	id := f.only().ID
	svc.Annotations = map[string]string{AnnotationInternal: "true"}
	f.nodes = f.nodes[1:]
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, svc, f.nodes); err != nil {
		t.Fatal(err)
	}
	lb := f.only()
	if lb.ID != id || len(lb.FloatingIPs) != 1 || len(members(lb.Pools[0])) != 1 {
		t.Fatal(lb.ID, lb.FloatingIPs, members(lb.Pools[0]))
	}
	wantRecreate(t, f, f.ensure(svc), id)
}

// wantRecreate is a refused setting: an error saying what to do, nothing gone.
func wantRecreate(t *testing.T, f *fixture, err error, id string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "delete and recreate the Service") {
		t.Fatal("got", err)
	}
	if f.only().ID != id || slices.Contains(f.api.Log, "DELETE /projects/"+fakeapi.Project+"/load-balancers/"+id) {
		t.Fatal("deleted", f.api.Log)
	}
}

func TestChangedSubnetIsRefused(t *testing.T) {
	f := newFixture(t)
	f.route()
	svc := service(nil)
	f.mustEnsure(svc)
	id := f.only().ID
	f.api.Lock()
	f.api.Networks[0].Subnets = append(f.api.Networks[0].Subnets, manageit.Subnet{ID: "sub2", CIDR: "192.168.1.0/24", IPVersion: 4})
	f.api.Routers[0].Subnets = append(f.api.Routers[0].Subnets, manageit.Subnet{ID: "sub2"})
	f.api.Unlock()
	f.p.loadBalancers.cloud = newAccess(t, f.api)
	svc.Annotations = map[string]string{AnnotationSubnet: "sub2"}
	wantRecreate(t, f, f.ensure(svc), id)
	svc.Annotations = map[string]string{AnnotationSubnet: privateSub}
	f.mustEnsure(svc)
}

// broken puts the only load balancer in a state a new one would be tried for.
func broken(f *fixture, how string) {
	f.api.Lock()
	defer f.api.Unlock()
	lb := f.api.LBs[0]
	switch how {
	case "failed":
		lb.ProvisioningStatus = manageit.LoadBalancerError
	case "without its public address":
		lb.FloatingIPs = []manageit.FloatingIP{}
	}
}

// The service controller hands a node sync the object it cached, which may
// predate the status: nothing may be concluded from a missing address.
func TestServedLoadBalancerIsNeverDeleted(t *testing.T) {
	for _, how := range []string{"failed", "without its public address"} {
		t.Run(how, func(t *testing.T) {
			f := newFixture(t)
			f.mustEnsure(service(nil))
			id := f.only().ID
			broken(f, how)
			time.Sleep(50 * time.Millisecond)
			stale := service(nil)
			if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, stale, f.nodes); err == nil {
				t.Error("a node sync must report it")
			}
			if err := f.ensure(service(nil)); err == nil {
				t.Error("expected an error")
			}
			if f.count() != 1 || f.only().ID != id || f.api.Count("DELETE", "/load-balancers/") != 0 {
				t.Fatal("deleted", f.api.Log)
			}
		})
	}
}

func TestNodeSyncDeletesNoDuplicate(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	f.api.Lock()
	second := *f.api.LBs[0]
	// One that a reconciliation would delete: never given out.
	second.ID, second.CreatedAt, second.FloatingIPs = "newer", second.CreatedAt.Add(time.Hour), []manageit.FloatingIP{}
	second.Description = strings.Replace(second.Description, "served=true", "served=false", 1)
	f.api.LBs = append(f.api.LBs, &second)
	f.api.Unlock()
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, svc, f.nodes); err != nil {
		t.Fatal(err)
	}
	if f.count() != 2 || f.api.Count("DELETE", "/load-balancers/") != 0 {
		t.Fatal("deleted", f.api.Log)
	}
}

func TestNodeSyncOnlyTouchesMembers(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	svc.Annotations = map[string]string{
		annotationPrefix + "of-a-newer-version": "x",
		AnnotationAlgorithm:                     "no-such",
		AnnotationProxyProtocol:                 "v2",
	}
	before := len(f.api.Log)
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, svc, f.nodes[1:]); err != nil {
		t.Fatal(err)
	}
	if got := members(f.only().Pools[0]); !maps.Equal(got, map[string]int{"192.168.0.11": 30080}) {
		t.Fatal(got)
	}
	for _, line := range f.api.Log[before:] {
		if !strings.HasPrefix(line, "GET ") && !strings.Contains(line, "/members") {
			t.Fatal("changed something else:", line)
		}
	}
}

func TestInternalAddressIsAProxy(t *testing.T) {
	f := newFixture(t)
	svc := service(map[string]string{AnnotationInternal: "true"})
	f.mustEnsure(svc)
	mode := svc.Status.LoadBalancer.Ingress[0].IPMode
	if mode == nil || *mode != v1.LoadBalancerIPModeProxy {
		t.Fatal("kube-proxy would take the address as its own")
	}
}

func TestNoCredit(t *testing.T) {
	f := newFixture(t)
	f.api.Faults = []*fakeapi.Fault{{Match: "POST /load-balancers", Status: 402}}
	err := f.ensure(service(nil))
	if !manageit.IsInsufficientCredit(err) || f.count() != 0 {
		t.Fatal(err, f.count())
	}
	if n := f.api.Count("POST", "/load-balancers"); n != 1 {
		t.Fatalf("asked %d times", n)
	}
}

// The mark precedes the address, and survives a description rewritten by hand.
func TestServedMark(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	if mark, ok := readTag(f.only().Description); !ok || !mark.served {
		t.Fatal(f.only().Description)
	}
	f.api.Lock()
	f.api.LBs[0].Description = "our web shop"
	f.api.Unlock()
	broken(f, "failed")
	if err := f.ensure(service(nil)); err == nil || f.count() != 1 {
		t.Fatal("deleted a load balancer of unknown history", err)
	}
}

func TestOldFailedLoadBalancerIsLeft(t *testing.T) {
	f := newFixture(t)
	f.api.NoPublicIP = 1
	if err := f.ensure(service(nil)); err == nil {
		t.Fatal("expected the quota error")
	}
	f.api.Lock()
	f.api.LBs[0].CreatedAt = time.Now().Add(-2 * maxReplaceAge)
	f.api.Unlock()
	time.Sleep(50 * time.Millisecond)
	if err := f.ensure(service(nil)); err == nil || f.api.Count("DELETE", "/load-balancers/") != 0 {
		t.Fatal(err, f.api.Log)
	}
}

// The service controller retries a failed node sync by reconciling the Service,
// and does not sync the same nodes again: a refused setting must not leave the
// members behind.
func TestRefusedServiceStillGetsItsNodes(t *testing.T) {
	refused := map[string]map[string]string{
		"an unknown annotation": {annotationPrefix + "of-a-newer-version": "x"},
		"a changed visibility":  {AnnotationInternal: "true"},
	}
	for name, annotations := range refused {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			f.mustEnsure(svc)
			svc.Annotations = annotations
			f.nodes = f.nodes[1:]
			if err := f.ensure(svc); err == nil {
				t.Fatal("expected the refusal")
			}
			if got := members(f.only().Pools[0]); !maps.Equal(got, map[string]int{"192.168.0.11": 30080}) {
				t.Fatal(got)
			}
		})
	}
}

func TestFailedLoadBalancerIsLookedAtAgain(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	broken(f, "failed")
	before := f.api.Count("PATCH", "/load-balancers/")
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, svc, f.nodes); err == nil {
		t.Fatal("expected an error")
	}
	if f.api.Count("PATCH", "/load-balancers/") != before+1 {
		t.Fatal("a repair would never be seen")
	}
}

// A node sync can still hold the Service as it was before a change.
func TestOldServiceDoesNotBringBackAnOldPort(t *testing.T) {
	f := newFixture(t)
	old := service(nil)
	f.mustEnsure(old)
	now := old.DeepCopy()
	now.Spec.Ports[0].NodePort = 31000
	f.mustEnsure(now)
	if err := f.p.loadBalancers.UpdateLoadBalancer(context.Background(), clusterName, old, f.nodes); err != nil {
		t.Fatal(err)
	}
	for _, port := range members(f.only().Pools[0]) {
		if port != 31000 {
			t.Fatal(members(f.only().Pools[0]))
		}
	}
}

// What the API keeps refusing is reported, not repeated for ever.
func TestPermanentRefusalsEnd(t *testing.T) {
	tests := map[string]*fakeapi.Fault{
		"not found on a change": {Match: "POST /members", Status: 404, Times: 1000},
		"a list that is gone":   {Match: "GET /load-balancers", Status: 404, Times: 1000},
		"a busy description":    {Match: "PATCH ", Status: 409, Times: 1000},
	}
	for name, fault := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			f.mustEnsure(svc)
			f.api.Lock()
			f.api.LBs[0].Description = "rewritten by hand"
			f.api.LBs[0].Pools[0].Members = f.api.LBs[0].Pools[0].Members[:1]
			if name == "a busy description" {
				f.api.LBs[0].Pools[0].Members = nil
			}
			f.api.Faults = []*fakeapi.Fault{fault}
			f.api.Unlock()
			before := len(f.api.Log)
			_, err := f.p.loadBalancers.EnsureLoadBalancer(context.Background(), clusterName, svc, f.nodes)
			var retry *cpapi.RetryError
			if err == nil || errors.As(err, &retry) {
				t.Fatal("got", err)
			}
			if n := len(f.api.Log) - before; n > 60 {
				t.Fatalf("%d requests", n)
			}
		})
	}
}

// Each of these alone keeps a load balancer that did not come up from being
// deleted.
func TestEachGuardAgainstReplacing(t *testing.T) {
	unserved := func(lb *manageit.LoadBalancer) {
		lb.Description = strings.Replace(lb.Description, "served=true", "served=false", 1)
	}
	tests := map[string]struct {
		keepStatus bool
		arrange    func(*manageit.LoadBalancer)
	}{
		"the Service has an address": {keepStatus: true, arrange: func(lb *manageit.LoadBalancer) {
			unserved(lb)
			lb.FloatingIPs = []manageit.FloatingIP{}
		}},
		"the mark is gone": {arrange: func(lb *manageit.LoadBalancer) {
			lb.Description = ""
			lb.FloatingIPs = []manageit.FloatingIP{}
		}},
		"the address is bound": {arrange: func(lb *manageit.LoadBalancer) {
			unserved(lb)
			lb.ProvisioningStatus = manageit.LoadBalancerError
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			f.mustEnsure(svc)
			f.api.Lock()
			tt.arrange(f.api.LBs[0])
			f.api.Unlock()
			time.Sleep(50 * time.Millisecond)
			if !tt.keepStatus {
				svc = service(nil)
			}
			if err := f.ensure(svc); err == nil {
				t.Error("expected an error")
			}
			if f.count() != 1 || f.api.Count("DELETE", "/load-balancers/") != 0 {
				t.Fatal("deleted", f.api.Log)
			}
		})
	}
}

// second adds a copy of the only load balancer, a little younger.
func second(f *fixture, change func(*manageit.LoadBalancer)) {
	f.api.Lock()
	defer f.api.Unlock()
	extra := *f.api.LBs[0]
	extra.ID, extra.CreatedAt = "newer", extra.CreatedAt.Add(time.Second)
	if change != nil {
		change(&extra)
	}
	f.api.LBs = append(f.api.LBs, &extra)
}

func TestTwoServedAreBothKept(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	second(f, nil)
	if err := f.ensure(svc); err == nil {
		t.Error("expected an error")
	}
	if f.count() != 2 || f.api.Count("DELETE", "/load-balancers/") != 0 {
		t.Fatal("deleted", f.api.Log)
	}
}

func TestBusySpareIsNotForgotten(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	second(f, func(lb *manageit.LoadBalancer) {
		lb.Description = strings.Replace(lb.Description, "served=true", "served=false", 1)
		lb.FloatingIPs = []manageit.FloatingIP{}
		lb.ProvisioningStatus = manageit.LoadBalancerPendingCreate
	})
	_, err := f.p.loadBalancers.EnsureLoadBalancer(context.Background(), clusterName, svc, f.nodes)
	var retry *cpapi.RetryError
	if !errors.As(err, &retry) || !strings.Contains(err.Error(), "spare") {
		t.Fatal("got", err)
	}
}

// Every lasting error of a reconciliation must still leave the members right.
func TestLastingErrorsStillUpdateMembers(t *testing.T) {
	tests := map[string]func(*fixture, *v1.Service){
		"an unknown subnet":  func(_ *fixture, s *v1.Service) { s.Annotations = map[string]string{AnnotationSubnet: "nope"} },
		"an unknown network": func(_ *fixture, s *v1.Service) { s.Annotations = map[string]string{AnnotationNetwork: "nope"} },
		"two that claim it":  func(f *fixture, _ *v1.Service) { second(f, nil) },
		"a foreign listener": func(f *fixture, s *v1.Service) {
			f.api.Lock()
			defer f.api.Unlock()
			f.api.LBs[0].Listeners = append(f.api.LBs[0].Listeners, manageit.Listener{ID: "x", Name: "mine", Protocol: "TCP", ProtocolPort: 443})
			s.Spec.Ports = append(s.Spec.Ports, v1.ServicePort{Name: "tls", Port: 443, NodePort: 30443})
		},
	}
	for name, arrange := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(nil)
			f.mustEnsure(svc)
			arrange(f, svc)
			f.nodes = f.nodes[1:]
			if err := f.ensure(svc); err == nil {
				t.Fatal("expected an error")
			}
			f.api.Lock()
			defer f.api.Unlock()
			for _, pool := range f.api.LBs[0].Pools {
				if got := members(pool); len(got) != 1 || got["192.168.0.11"] == 0 {
					t.Fatal(got)
				}
			}
		})
	}
}

// Someone renamed it and rewrote its description in the console.
func TestUnrecognisableLoadBalancer(t *testing.T) {
	f := newFixture(t)
	svc := service(nil)
	f.mustEnsure(svc)
	f.api.Lock()
	f.api.LBs[0].Name, f.api.LBs[0].Description = "web shop", "ours"
	f.api.Unlock()
	ctx := context.Background()
	writes := f.writes()
	if err := f.ensure(svc); err == nil || !strings.Contains(err.Error(), "neither its name nor its mark") {
		t.Error("ensure", err)
	}
	if _, _, err := f.p.loadBalancers.GetLoadBalancer(ctx, clusterName, svc); err == nil {
		t.Error("get")
	}
	if err := f.p.loadBalancers.EnsureLoadBalancerDeleted(ctx, clusterName, svc); err == nil {
		t.Error("delete")
	}
	if f.count() != 1 || f.writes() != writes {
		t.Fatal("touched", f.api.Log)
	}
}

func TestOldFailureIsWordedAsSuch(t *testing.T) {
	f := newFixture(t)
	f.api.NoPublicIP = 1
	_ = f.ensure(service(nil))
	f.api.Lock()
	f.api.LBs[0].CreatedAt = time.Now().Add(-2 * maxReplaceAge)
	f.api.Unlock()
	time.Sleep(50 * time.Millisecond)
	err := f.ensure(service(nil))
	if err == nil || !strings.Contains(err.Error(), "over an hour") || strings.Contains(err.Error(), "may have served") {
		t.Fatal(err)
	}
}
