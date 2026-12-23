package ccm

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	cloudprovider "k8s.io/cloud-provider"
	cpapi "k8s.io/cloud-provider/api"
	"k8s.io/klog/v2"
)

// How often a load balancer that does not come up is replaced.
const maxRecreates = 3

// How old the lists of networks and routers may be.
const networkListAge = time.Minute

type loadBalancers struct {
	cloud    *cloud.Cloud
	opts     Options
	recorder record.EventRecorder

	mu    sync.Mutex
	locks map[string]*sync.Mutex
	// seen is when a load balancer was first found changing.
	seen      map[string]time.Time
	recreated map[string]int
	replaced  map[string]bool
}

var _ cloudprovider.LoadBalancer = (*loadBalancers)(nil)

// GetLoadBalancerName returns the name of the Service's load balancer.
func (l *loadBalancers) GetLoadBalancerName(_ context.Context, cluster string, service *v1.Service) string {
	return Name(cluster, service)
}

// lock lets one operation at a time work on a Service's load balancer: the API
// refuses changes while one is in progress.
func (l *loadBalancers) lock(service *v1.Service) func() {
	l.mu.Lock()
	m := l.locks[string(service.UID)]
	if m == nil {
		m = &sync.Mutex{}
		l.locks[string(service.UID)] = m
	}
	l.mu.Unlock()
	m.Lock()
	return m.Unlock
}

// find returns every load balancer that is this Service's, by name or by tag,
// whatever its state.
func (l *loadBalancers) find(ctx context.Context, cluster string, service *v1.Service) ([]manageit.LoadBalancer, error) {
	all, err := l.cloud.API.LoadBalancers.List(ctx, l.cloud.Project)
	if err != nil {
		return nil, err
	}
	name := Name(cluster, service)
	return slices.DeleteFunc(all, func(lb manageit.LoadBalancer) bool {
		return lb.Name != name && !tagged(lb.Description, cluster, service)
	}), nil
}

// GetLoadBalancer reports whether the Service has a load balancer.
func (l *loadBalancers) GetLoadBalancer(ctx context.Context, cluster string, service *v1.Service) (*v1.LoadBalancerStatus, bool, error) {
	found, err := l.find(ctx, cluster, service)
	if err != nil || len(found) == 0 {
		return nil, false, err
	}
	w, err := parse(service)
	if err != nil {
		w = &wish{internal: len(found[0].FloatingIPs) == 0}
	}
	return status(&found[0], w), true, nil
}

// EnsureLoadBalancer brings the load balancer of a Service to what it asks.
func (l *loadBalancers) EnsureLoadBalancer(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) (*v1.LoadBalancerStatus, error) {
	return l.reconcile(ctx, cluster, service, nodes, true)
}

// UpdateLoadBalancer brings the members up to date. It never creates a load
// balancer: it is also called for Services that are being deleted.
func (l *loadBalancers) UpdateLoadBalancer(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) error {
	if service.DeletionTimestamp != nil {
		return nil
	}
	_, err := l.reconcile(ctx, cluster, service, nodes, false)
	return err
}

// EnsureLoadBalancerDeleted deletes the Service's load balancer. The API
// releases its public address with it.
func (l *loadBalancers) EnsureLoadBalancerDeleted(ctx context.Context, cluster string, service *v1.Service) error {
	defer l.lock(service)()
	found, err := l.find(ctx, cluster, service)
	if err != nil {
		return err
	}
	for _, lb := range found {
		if err := l.delete(ctx, lb.ID); err != nil {
			if manageit.IsConflict(err) {
				return cpapi.NewRetryError("the load balancer is changing and cannot be deleted yet", l.cloud.Poll)
			}
			return err
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.recreated, string(service.UID))
	return nil
}

func (l *loadBalancers) delete(ctx context.Context, id string) error {
	klog.InfoS("deleting load balancer", "loadBalancer", id)
	if err := l.cloud.API.LoadBalancers.Delete(ctx, l.cloud.Project, id); err != nil && !manageit.IsNotFound(err) {
		return err
	}
	return nil
}

// pendingFor is how long the load balancer has been seen changing.
func (l *loadBalancers) pendingFor(id string, pending bool) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !pending {
		delete(l.seen, id)
		return 0
	}
	since, ok := l.seen[id]
	if !ok {
		l.seen[id] = time.Now()
		return 0
	}
	return time.Since(since)
}

// poke re-describes a load balancer, which makes the API look at its real state
// again and finish what it gave up on.
func (l *loadBalancers) poke(ctx context.Context, lb *manageit.LoadBalancer, description string) error {
	l.mu.Lock()
	l.seen[lb.ID] = time.Now()
	l.mu.Unlock()
	_, err := l.cloud.API.LoadBalancers.Update(ctx, l.cloud.Project, lb.ID, manageit.LoadBalancerUpdateRequest{Description: &description})
	if manageit.IsConflict(err) {
		return nil
	}
	return err
}

// hasServed reports whether the Service has an address from the load balancer
// there is now, rather than none or one from a load balancer just replaced.
func (l *loadBalancers) hasServed(service *v1.Service) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(service.Status.LoadBalancer.Ingress) > 0 && !l.replaced[string(service.UID)]
}

func settling(lb *manageit.LoadBalancer) bool {
	return lb.ProvisioningStatus != manageit.LoadBalancerActive && lb.ProvisioningStatus != manageit.LoadBalancerError
}

// replaceFailed deletes a load balancer that never served, to be made again.
func (l *loadBalancers) replaceFailed(ctx context.Context, service *v1.Service, lb *manageit.LoadBalancer, why string) error {
	if l.hasServed(service) {
		return fmt.Errorf("load balancer %s %s; it has served the Service, so it is not replaced: fix it, or delete the Service", lb.ID, why)
	}
	l.mu.Lock()
	count := l.recreated[string(service.UID)]
	l.mu.Unlock()
	if count >= maxRecreates {
		return fmt.Errorf("load balancer %s %s after %d attempts: check the project's public address quota and balance, then delete the Service and create it again", lb.ID, why, count)
	}
	l.recorder.Eventf(service, v1.EventTypeWarning, "ReplacingLoadBalancer", "The load balancer %s; replacing it", why)
	if err := l.delete(ctx, lb.ID); err != nil {
		return err
	}
	l.mu.Lock()
	l.recreated[string(service.UID)]++
	l.mu.Unlock()
	return nil
}

// reconcile makes one change at a time, waiting for the load balancer between
// them, until nothing differs or its time is up.
func (l *loadBalancers) reconcile(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node, create bool) (*v1.LoadBalancerStatus, error) {
	w, err := parse(service)
	if err != nil {
		return nil, err
	}
	defer l.lock(service)()

	backends, err := l.backends(ctx, w, nodes)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(l.opts.Budget)
	waitingFor := "the load balancer"
	busy := 0

	for {
		found, err := l.find(ctx, cluster, service)
		if err != nil {
			return nil, err
		}
		lb, err := l.choose(ctx, cluster, service, found)
		if err != nil {
			return nil, err
		}
		if lb == nil {
			if !create {
				return nil, nil
			}
			if err := l.create(ctx, cluster, service, w, backends); err != nil {
				if !manageit.IsConflict(err) {
					return nil, fmt.Errorf("creating the load balancer: %w", err)
				}
				waitingFor = err.Error()
			}
		} else {
			done, change, err := l.step(ctx, cluster, service, w, backends, lb, create)
			switch {
			case manageit.IsConflict(err):
				// Busy, or permanently refused: do not repeat it forever.
				if busy++; busy > 10 {
					return nil, err
				}
				waitingFor = err.Error()
			case manageit.IsNotFound(err):
			case err != nil:
				return nil, err
			case done:
				l.mu.Lock()
				delete(l.recreated, string(service.UID))
				delete(l.replaced, string(service.UID))
				l.mu.Unlock()
				return status(lb, w), nil
			default:
				busy, waitingFor = 0, change
			}
		}
		if time.Now().After(deadline) {
			return nil, cpapi.NewRetryError("still waiting: "+waitingFor, l.cloud.Poll)
		}
		if err := cloud.Sleep(ctx, l.cloud.Poll); err != nil {
			return nil, err
		}
	}
}

// choose picks the load balancer to keep and removes exact duplicates.
func (l *loadBalancers) choose(ctx context.Context, cluster string, service *v1.Service, found []manageit.LoadBalancer) (*manageit.LoadBalancer, error) {
	if len(found) == 0 {
		return nil, nil
	}
	slices.SortFunc(found, func(a, b manageit.LoadBalancer) int {
		serves := func(lb manageit.LoadBalancer) bool {
			for _, ingress := range service.Status.LoadBalancer.Ingress {
				if ingress.IP == lb.VIPAddress || slices.ContainsFunc(lb.FloatingIPs, func(ip manageit.FloatingIP) bool { return ip.Address == ingress.IP }) {
					return true
				}
			}
			return false
		}
		switch {
		case serves(a) != serves(b):
			if serves(a) {
				return -1
			}
			return 1
		}
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(a.ID, b.ID))
	})
	for _, extra := range found[1:] {
		if extra.Name != Name(cluster, service) || !tagged(extra.Description, cluster, service) {
			return nil, fmt.Errorf("load balancers %s and %s both claim this Service: delete one", found[0].ID, extra.ID)
		}
		if err := l.delete(ctx, extra.ID); err != nil && !manageit.IsConflict(err) {
			return nil, err
		}
	}
	return &found[0], nil
}

// step looks at an existing load balancer and does the next thing about it. It
// is done when nothing is left to do, and otherwise says what it waits for.
// Only mayReplace lets it delete one for a setting that changed.
func (l *loadBalancers) step(ctx context.Context, cluster string, service *v1.Service, w *wish, backends []backend, lb *manageit.LoadBalancer, mayReplace bool) (bool, string, error) {
	switch lb.ProvisioningStatus {
	case manageit.LoadBalancerPendingDelete, manageit.LoadBalancerDeleted:
		return false, "the old load balancer to go", nil
	}

	recorded, hasTag := readTag(lb.Description)
	if !hasTag {
		recorded = tag{internal: len(lb.FloatingIPs) == 0}
	}

	// Explicit changes that the API cannot make in place.
	was := recorded
	replace := w.internal != recorded.internal
	if !hasTag {
		replace = w.internal && len(lb.FloatingIPs) > 0
	}
	if w.subnet != "" || w.network != "" {
		subnet, err := l.annotatedSubnet(ctx, w)
		if err != nil {
			return false, "", err
		}
		replace = replace || (hasTag && recorded.subnet != subnet)
		recorded.subnet = subnet
	}
	if replace && !mayReplace {
		// A node update keeps the members of what is there up to date.
		kept := *w
		kept.internal, kept.subnet, kept.network = was.internal, "", ""
		w, recorded, replace = &kept, was, false
	}
	if replace {
		// Nothing is deleted unless its successor can be ordered.
		if _, err := l.plan(ctx, cmp.Or(w.plan, l.opts.DefaultPlan)); err != nil {
			return false, "", err
		}
		if _, err := l.vipSubnet(ctx, w, backends); err != nil {
			return false, "", err
		}
		// Deleting releases the address even if the platform then says busy.
		if settling(lb) && len(lb.FloatingIPs) > 0 && l.pendingFor(lb.ID, true) <= l.opts.StuckAfter {
			return false, "the load balancer to settle before it is replaced", nil
		}
		l.mu.Lock()
		l.replaced[string(service.UID)] = true
		l.mu.Unlock()
		l.recorder.Event(service, v1.EventTypeWarning, "ReplacingLoadBalancer", "The visibility or subnet changed: replacing the load balancer, its address changes")
		return false, "the load balancer to be replaced", l.delete(ctx, lb.ID)
	}

	noAddress := !w.internal && len(lb.FloatingIPs) == 0 && time.Since(lb.CreatedAt) > l.opts.StuckAfter
	switch {
	case lb.ProvisioningStatus == manageit.LoadBalancerError:
		if l.hasServed(service) {
			// Have the API look again, in case it has been repaired.
			if err := l.poke(ctx, lb, lb.Description); err != nil {
				return false, "", err
			}
		}
		return false, "a new load balancer", l.replaceFailed(ctx, service, lb, "failed")
	case noAddress:
		return false, "a load balancer with a public address", l.replaceFailed(ctx, service, lb, "has no public address")
	case !w.internal && len(lb.FloatingIPs) == 0:
		return false, "the public address", nil
	}

	pending := lb.ProvisioningStatus != manageit.LoadBalancerActive
	if age := l.pendingFor(lb.ID, pending); pending {
		if age > l.opts.StuckAfter {
			return false, "the load balancer to leave " + string(lb.ProvisioningStatus), l.poke(ctx, lb, lb.Description)
		}
		return false, "the load balancer to leave " + string(lb.ProvisioningStatus), nil
	}

	l.warnPlan(ctx, service, w, lb)
	change, err := l.nextChange(ctx, Name(cluster, service), w, backends, lb)
	if err != nil {
		return false, "", err
	}
	if change != nil {
		klog.InfoS("changing load balancer", "loadBalancer", lb.ID, "change", change.what)
		return false, change.what, change.apply()
	}

	if description := describe(cluster, service, tag{internal: w.internal, subnet: recorded.subnet}); hasTag && lb.Description != description {
		return false, "the description", l.poke(ctx, lb, description)
	} else if !hasTag && !tagged(lb.Description, cluster, service) {
		return false, "the description", l.poke(ctx, lb, description)
	}
	// The address is allocated first and bound once the load balancer is up.
	if !w.internal && lb.FloatingIPs[0].FixedIPAddress == "" {
		if l.pendingFor(lb.ID+"/address", true) > l.opts.StuckAfter/6 {
			l.pendingFor(lb.ID+"/address", false)
			return false, "the public address to be bound", l.poke(ctx, lb, lb.Description)
		}
		return false, "the public address to be bound", nil
	}
	return true, "", nil
}

func status(lb *manageit.LoadBalancer, w *wish) *v1.LoadBalancerStatus {
	address := lb.VIPAddress
	if !w.internal {
		address = ""
		if len(lb.FloatingIPs) > 0 && lb.FloatingIPs[0].FixedIPAddress != "" {
			address = lb.FloatingIPs[0].Address
		}
	}
	if address == "" {
		return &v1.LoadBalancerStatus{}
	}
	ingress := v1.LoadBalancerIngress{IP: address}
	if w.proxyProtocol != "" {
		// Cluster traffic must go through the load balancer too, or it arrives
		// without the PROXY header.
		mode := v1.LoadBalancerIPModeProxy
		ingress.IPMode = &mode
	}
	return &v1.LoadBalancerStatus{Ingress: []v1.LoadBalancerIngress{ingress}}
}

func (l *loadBalancers) plan(ctx context.Context, name string) (*manageit.LoadBalancerFlavor, error) {
	flavors, err := l.cloud.API.LoadBalancerFlavors.List(ctx)
	if err != nil {
		return nil, err
	}
	name = strings.TrimSpace(name)
	var best *manageit.LoadBalancerFlavor
	for i, f := range flavors {
		switch {
		case name != "":
			if strings.EqualFold(f.Name, name) || strconv.Itoa(f.ID) == name {
				return &flavors[i], nil
			}
		case f.Active && (best == nil || f.HourlyPrice < best.HourlyPrice):
			best = &flavors[i]
		}
	}
	if best == nil {
		if name != "" {
			return nil, fmt.Errorf("there is no load balancer plan %q", name)
		}
		return nil, errors.New("the platform offers no load balancer plan")
	}
	return best, nil
}

func (l *loadBalancers) warnPlan(ctx context.Context, service *v1.Service, w *wish, lb *manageit.LoadBalancer) {
	if w.plan == "" || lb.Flavor == nil || strings.EqualFold(lb.Flavor.Name, w.plan) || strconv.Itoa(lb.Flavor.ID) == w.plan {
		return
	}
	l.recorder.Eventf(service, v1.EventTypeWarning, "PlanNotChanged", "The load balancer keeps plan %q: a plan cannot be changed, delete and create the Service to get %q", lb.Flavor.Name, w.plan)
}

// subnets returns the private subnets by ID and the networks they are on.
func (l *loadBalancers) subnets(ctx context.Context) (map[string]manageit.Subnet, map[string]string, error) {
	networks, err := l.cloud.Networks(ctx, time.Now().Add(-networkListAge))
	if err != nil {
		return nil, nil, err
	}
	subnets, networkOf := map[string]manageit.Subnet{}, map[string]string{}
	for _, network := range networks {
		for _, subnet := range network.Subnets {
			subnets[subnet.ID], networkOf[subnet.ID] = subnet, network.ID
		}
	}
	return subnets, networkOf, nil
}

func (l *loadBalancers) annotatedSubnet(ctx context.Context, w *wish) (string, error) {
	subnets, networkOf, err := l.subnets(ctx)
	if err != nil {
		return "", err
	}
	if w.subnet != "" {
		if _, ok := subnets[w.subnet]; !ok {
			return "", fmt.Errorf("the project has no subnet %q", w.subnet)
		}
		return w.subnet, nil
	}
	var found []string
	for id, subnet := range subnets {
		if networkOf[id] == w.network && subnet.IPVersion != 6 {
			found = append(found, id)
		}
	}
	if len(found) == 0 {
		return "", fmt.Errorf("the project has no network %q with an IPv4 subnet", w.network)
	}
	slices.Sort(found)
	return found[0], nil
}

// routed reports whether a public address can reach the subnet.
func (l *loadBalancers) routed(ctx context.Context, subnet string) (bool, error) {
	routers, err := l.cloud.Routers(ctx, time.Now().Add(-networkListAge))
	if err != nil {
		return false, err
	}
	for _, router := range routers {
		if router.ExternalGateway && slices.ContainsFunc(router.Subnets, func(s manageit.Subnet) bool { return s.ID == subnet }) {
			return true, nil
		}
	}
	return false, nil
}

// backends turns the nodes into member addresses, finding the private subnet of
// each.
func (l *loadBalancers) backends(ctx context.Context, w *wish, nodes []*v1.Node) ([]backend, error) {
	if len(nodes) == 0 {
		return nil, nil
	}
	subnets, networkOf, err := l.subnets(ctx)
	if err != nil {
		return nil, err
	}
	if _, ok := subnets[w.memberSubnet]; w.memberSubnet != "" && !ok {
		return nil, fmt.Errorf("the project has no subnet %q", w.memberSubnet)
	}
	var backends []backend
	for _, node := range nodes {
		var best *backend
		for _, address := range node.Status.Addresses {
			ip, err := netip.ParseAddr(address.Address)
			if address.Type != v1.NodeInternalIP || err != nil || !ip.Is4() {
				continue
			}
			var on []string
			for id, subnet := range subnets {
				if subnetContains(subnet, ip) && (w.memberSubnet == "" || id == w.memberSubnet) {
					on = append(on, id)
				}
			}
			if len(on) > 1 {
				if on, err = l.ofServer(ctx, node, on, networkOf); err != nil {
					return nil, err
				}
			}
			candidate := backend{name: node.Name, address: ip.String()}
			if len(on) == 1 {
				candidate.subnet = on[0]
			}
			// An address on a private network wins over the others.
			if best == nil || (best.subnet == "" && candidate.subnet != "") {
				best = &candidate
			}
		}
		if best == nil {
			klog.InfoS("node has no internal IPv4 address: leaving it out", "node", node.Name)
			continue
		}
		backends = append(backends, *best)
	}
	if len(backends) == 0 {
		return nil, errors.New("no node has an internal IPv4 address")
	}
	slices.SortFunc(backends, func(a, b backend) int { return strings.Compare(a.name, b.name) })
	return backends, nil
}

// ofServer narrows overlapping subnets to the networks the node's server is on.
func (l *loadBalancers) ofServer(ctx context.Context, node *v1.Node, subnets []string, networkOf map[string]string) ([]string, error) {
	servers, err := l.cloud.Servers(ctx, time.Now().Add(-networkListAge))
	if err != nil {
		return nil, err
	}
	var on []string
	for _, server := range servers {
		if node.Spec.ProviderID != ProviderID(l.cloud.Project, server.ID) {
			continue
		}
		for _, id := range subnets {
			if slices.ContainsFunc(server.Networks, func(n manageit.Network) bool { return n.ID == networkOf[id] }) {
				on = append(on, id)
			}
		}
	}
	if len(on) != 1 {
		return nil, fmt.Errorf("the address of node %s is in several subnets: set %s", node.Name, AnnotationMemberSubnet)
	}
	return on, nil
}

// vipSubnet chooses where the load balancer's own address goes. Empty means the
// shared network, which only public load balancers use.
func (l *loadBalancers) vipSubnet(ctx context.Context, w *wish, backends []backend) (string, error) {
	annotated := w.subnet != "" || w.network != ""
	subnet := ""
	if annotated {
		var err error
		if subnet, err = l.annotatedSubnet(ctx, w); err != nil {
			return "", err
		}
	} else if i := slices.IndexFunc(backends, func(b backend) bool { return b.subnet != "" }); i >= 0 {
		subnet = backends[i].subnet
	}
	if w.internal {
		if subnet == "" {
			return "", fmt.Errorf("an internal load balancer needs a private network: put the nodes on one, or set %s", AnnotationSubnet)
		}
		return subnet, nil
	}
	if subnet == "" {
		return "", nil
	}
	routed, err := l.routed(ctx, subnet)
	switch {
	case err != nil:
		return "", err
	case routed:
		return subnet, nil
	case annotated:
		return "", fmt.Errorf("subnet %s has no router with an external gateway, so it cannot have a public address", subnet)
	}
	return "", nil
}

func monitorSpec(p portWish) *manageit.HealthMonitorSpec {
	return &manageit.HealthMonitorSpec{Type: monitorType(p), Delay: 5, Timeout: 3, MaxRetries: 3, MaxRetriesDown: 3}
}

func (l *loadBalancers) create(ctx context.Context, cluster string, service *v1.Service, w *wish, backends []backend) error {
	plan, err := l.plan(ctx, cmp.Or(w.plan, l.opts.DefaultPlan))
	if err != nil {
		return err
	}
	subnet, err := l.vipSubnet(ctx, w, backends)
	if err != nil {
		return err
	}
	name := Name(cluster, service)
	request := manageit.LoadBalancerCreateRequest{
		Name:        name,
		Description: describe(cluster, service, tag{internal: w.internal, subnet: subnet}),
		Subnet:      subnet,
		Flavor:      plan.ID,
		IPv4:        !w.internal,
	}
	// Everything can be ordered at once when no member needs to name a subnet.
	if !slices.ContainsFunc(backends, func(b backend) bool { return b.subnet != subnet }) {
		for _, p := range w.ports {
			pool := &manageit.PoolSpec{Name: name + "-" + p.key(), Protocol: w.poolProtocol(p), Algorithm: w.algorithm, HealthMonitor: monitorSpec(p)}
			for _, b := range backends {
				pool.Members = append(pool.Members, manageit.MemberSpec{Name: b.name, Address: b.address, ProtocolPort: p.nodePort})
			}
			request.Listeners = append(request.Listeners, manageit.ListenerSpec{Name: name + "-" + p.key(), Protocol: p.protocol, ProtocolPort: p.port, DefaultPool: pool})
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	lb, err := cloud.Create(func() (*manageit.LoadBalancer, error) {
		found, err := l.find(ctx, cluster, service)
		if err != nil || len(found) == 0 {
			return nil, err
		}
		return &found[0], nil
	}, func(attempt int) (*manageit.LoadBalancer, error) {
		return l.cloud.API.LoadBalancers.Create(ctx, l.cloud.Project, request, l.cloud.Key(attempt, "load-balancer", string(body)))
	}, func(made *manageit.LoadBalancer) (*manageit.LoadBalancer, error) {
		return l.cloud.API.LoadBalancers.Get(ctx, l.cloud.Project, made.ID)
	})
	if err != nil {
		return err
	}
	klog.InfoS("load balancer ordered", "loadBalancer", lb.ID, "service", klog.KObj(service))
	return nil
}
