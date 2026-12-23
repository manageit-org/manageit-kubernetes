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

// How often a load balancer that does not come up is replaced, and how old it
// may be for that.
const (
	maxRecreates  = 3
	maxReplaceAge = time.Hour
)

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
	// ports are what the last reconciliation of a Service asked for. A node
	// update can be holding an older Service than that.
	ports map[string][]portWish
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
// whatever its state. One that only holds the Service's address is neither
// taken over nor forgotten: with none found, that is an error.
func (l *loadBalancers) find(ctx context.Context, cluster string, service *v1.Service) ([]manageit.LoadBalancer, error) {
	all, err := l.cloud.API.LoadBalancers.List(ctx, l.cloud.Project)
	if err != nil {
		return nil, err
	}
	name := Name(cluster, service)
	var found []manageit.LoadBalancer
	stray := ""
	for _, lb := range all {
		switch {
		case lb.Name == name || tagged(lb.Description, cluster, service):
			found = append(found, lb)
		case holds(&lb, service):
			stray = lb.ID
		}
	}
	if len(found) == 0 && stray != "" {
		return nil, fmt.Errorf("load balancer %s has the Service's address but neither its name nor its mark: give it the name %s again, or delete it", stray, name)
	}
	return found, nil
}

// holds reports whether the load balancer has an address the Service was given.
func holds(lb *manageit.LoadBalancer, service *v1.Service) bool {
	return slices.ContainsFunc(service.Status.LoadBalancer.Ingress, func(ingress v1.LoadBalancerIngress) bool {
		return ingress.IP != "" && (ingress.IP == lb.VIPAddress ||
			slices.ContainsFunc(lb.FloatingIPs, func(ip manageit.FloatingIP) bool { return ip.Address == ingress.IP }))
	})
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
	return l.reconcile(ctx, cluster, service, nodes)
}

// UpdateLoadBalancer brings the members up to date. It never creates or deletes
// a load balancer: it is given the service controller's cached Service, which
// may be older than its status, and is also called for Services being deleted.
func (l *loadBalancers) UpdateLoadBalancer(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) error {
	if service.DeletionTimestamp != nil {
		return nil
	}
	return l.updateMembers(ctx, cluster, service, nodes)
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
	delete(l.ports, string(service.UID))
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

// neverServed reports that the load balancer's address was never given out, as
// far as the API can tell. Without the mark that cannot be told.
func neverServed(lb *manageit.LoadBalancer) bool {
	mark, ok := readTag(lb.Description)
	bound := slices.ContainsFunc(lb.FloatingIPs, func(ip manageit.FloatingIP) bool { return ip.FixedIPAddress != "" })
	return ok && !mark.served && (mark.internal || !bound)
}

// replaceFailed deletes a load balancer that did not come up, to be made again.
func (l *loadBalancers) replaceFailed(ctx context.Context, service *v1.Service, lb *manageit.LoadBalancer, why string) error {
	kept := ""
	switch {
	case len(service.Status.LoadBalancer.Ingress) > 0 || !neverServed(lb):
		kept = "it may have served, so it is not replaced"
	case time.Since(lb.CreatedAt) > maxReplaceAge:
		kept = "it was ordered over an hour ago, so it is no longer replaced on its own"
	}
	if kept != "" {
		// Have the API look again, in case it has been repaired.
		if err := l.poke(ctx, lb, lb.Description); err != nil {
			return err
		}
		return fmt.Errorf("load balancer %s %s; %s: have it repaired, or delete and recreate the Service", lb.ID, why, kept)
	}
	l.mu.Lock()
	count := l.recreated[string(service.UID)]
	l.mu.Unlock()
	if count >= maxRecreates {
		return fmt.Errorf("load balancer %s %s after %d attempts: check the project's public address quota and balance, then delete and recreate the Service", lb.ID, why, count)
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

// until repeats step, waiting between, until it is done or the time is up. A
// step makes at most one change.
func (l *loadBalancers) until(ctx context.Context, step func() (done bool, waitingFor string, err error)) error {
	deadline := time.Now().Add(l.opts.Budget)
	busy := 0
	for {
		done, waitingFor, err := step()
		switch {
		case manageit.IsConflict(err), manageit.IsNotFound(err):
			// Busy or just gone, unless it goes on: do not repeat that forever.
			if busy++; busy > 10 {
				return err
			}
			waitingFor = err.Error()
		case err != nil:
			return err
		case done:
			return nil
		default:
			busy = 0
		}
		if time.Now().After(deadline) {
			return cpapi.NewRetryError("still waiting: "+waitingFor, l.cloud.Poll)
		}
		if err := cloud.Sleep(ctx, l.cloud.Poll); err != nil {
			return err
		}
	}
}

// reconcile creates the load balancer, or changes it until nothing differs.
func (l *loadBalancers) reconcile(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) (*v1.LoadBalancerStatus, error) {
	defer l.lock(service)()
	l.mu.Lock()
	l.ports[string(service.UID)] = memberWish(service).ports
	l.mu.Unlock()

	// An error that will not pass must not hold the members back: the service
	// controller retries a failed node update by coming here, and only here.
	refused := func(refusal error) error {
		if err := l.syncMembers(ctx, cluster, service, nodes); err != nil {
			// Not wrapped: the refusal decides how this is retried.
			return fmt.Errorf("%w; updating the members also failed: %v", refusal, err)
		}
		return refusal
	}
	w, err := parse(service)
	if err != nil {
		return nil, refused(err)
	}

	backends, err := l.backends(ctx, w, nodes)
	if err != nil {
		return nil, refused(err)
	}
	var result *v1.LoadBalancerStatus
	err = l.until(ctx, func() (bool, string, error) {
		found, err := l.find(ctx, cluster, service)
		if err != nil {
			return false, "", err
		}
		if len(found) == 0 {
			return false, "the load balancer", l.create(ctx, cluster, service, w, backends)
		}
		lb := l.choose(service, found)
		spare, err := l.removeDuplicates(ctx, cluster, service, found)
		if err != nil {
			return false, "", err
		}
		done, waitingFor, err := l.step(ctx, cluster, service, w, backends, lb)
		if done && spare {
			// It is paid for: come back until it has gone.
			done, waitingFor = false, "the spare load balancer to go"
		}
		if done && err == nil {
			l.mu.Lock()
			delete(l.recreated, string(service.UID))
			l.mu.Unlock()
			result = status(lb, w)
		}
		return done, waitingFor, err
	})
	var retry *cpapi.RetryError
	switch {
	case errors.As(err, &retry):
		return nil, err
	case err != nil:
		return nil, refused(err)
	}
	return result, nil
}

// updateMembers brings the members of the pools there are up to date, and
// changes nothing else.
func (l *loadBalancers) updateMembers(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) error {
	defer l.lock(service)()
	return l.syncMembers(ctx, cluster, service, nodes)
}

// syncMembers is updateMembers for a caller that holds the Service's lock.
func (l *loadBalancers) syncMembers(ctx context.Context, cluster string, service *v1.Service, nodes []*v1.Node) error {
	w := memberWish(service)
	l.mu.Lock()
	if ports, ok := l.ports[string(service.UID)]; ok {
		w.ports = ports
	}
	l.mu.Unlock()

	backends, err := l.backends(ctx, w, nodes)
	if err != nil {
		return err
	}
	return l.until(ctx, func() (bool, string, error) {
		found, err := l.find(ctx, cluster, service)
		if err != nil || len(found) == 0 {
			return err == nil, "", err
		}
		lb := l.choose(service, found)
		switch lb.ProvisioningStatus {
		case manageit.LoadBalancerPendingDelete, manageit.LoadBalancerDeleted:
			return true, "", nil
		case manageit.LoadBalancerError:
			// Have the API look again, in case it has been repaired.
			if err := l.poke(ctx, lb, lb.Description); err != nil {
				return false, "", err
			}
			return false, "", fmt.Errorf("load balancer %s has failed: its members are not updated", lb.ID)
		case manageit.LoadBalancerActive:
		default:
			waitingFor := "the load balancer to leave " + string(lb.ProvisioningStatus)
			if l.pendingFor(lb.ID, true) > l.opts.StuckAfter {
				return false, waitingFor, l.poke(ctx, lb, lb.Description)
			}
			return false, waitingFor, nil
		}
		l.pendingFor(lb.ID, false)
		for _, p := range w.ports {
			name := Name(cluster, service) + "-" + p.key()
			i := slices.IndexFunc(lb.Pools, func(pool manageit.Pool) bool { return pool.Name == name })
			if i < 0 {
				continue
			}
			if next := l.memberChange(ctx, lb, lb.Pools[i], p, backends); next != nil {
				klog.InfoS("changing load balancer", "loadBalancer", lb.ID, "change", next.what)
				return false, next.what, next.apply()
			}
		}
		if mark, ok := readTag(lb.Description); ok && !mark.internal && len(lb.FloatingIPs) == 0 {
			return false, "", fmt.Errorf("load balancer %s has no public address", lb.ID)
		}
		return true, "", nil
	})
}

// choose picks the load balancer that is the Service's: the one holding its
// address, else one that has served, else the oldest. It orders found so.
func (l *loadBalancers) choose(service *v1.Service, found []manageit.LoadBalancer) *manageit.LoadBalancer {
	rank := func(lb manageit.LoadBalancer) int {
		if holds(&lb, service) {
			return 0
		}
		if !neverServed(&lb) {
			return 1
		}
		return 2
	}
	slices.SortFunc(found, func(a, b manageit.LoadBalancer) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), a.CreatedAt.Compare(b.CreatedAt), strings.Compare(a.ID, b.ID))
	})
	return &found[0]
}

// removeDuplicates deletes the further load balancers of a Service that this
// controller made and never gave out. found is as ordered by choose. It reports
// whether one is too busy to be deleted yet.
func (l *loadBalancers) removeDuplicates(ctx context.Context, cluster string, service *v1.Service, found []manageit.LoadBalancer) (busy bool, err error) {
	for _, extra := range found[1:] {
		if extra.Name != Name(cluster, service) || !tagged(extra.Description, cluster, service) || !neverServed(&extra) {
			return false, fmt.Errorf("load balancers %s and %s both claim this Service: delete one", found[0].ID, extra.ID)
		}
		switch err := l.delete(ctx, extra.ID); {
		case manageit.IsConflict(err):
			busy = true
		case err != nil:
			return false, err
		}
	}
	return busy, nil
}

// step looks at an existing load balancer and does the next thing about it. It
// is done when nothing is left to do, and otherwise says what it waits for.
func (l *loadBalancers) step(ctx context.Context, cluster string, service *v1.Service, w *wish, backends []backend, lb *manageit.LoadBalancer) (bool, string, error) {
	switch lb.ProvisioningStatus {
	case manageit.LoadBalancerPendingDelete, manageit.LoadBalancerDeleted:
		return false, "the old load balancer to go", nil
	}

	// Without the mark, assume the worst: that it has served.
	mark, marked := readTag(lb.Description)
	if !marked {
		mark = tag{internal: len(lb.FloatingIPs) == 0, served: true}
	}
	if err := l.refuseRecreation(ctx, service, w, mark, marked, lb); err != nil {
		return false, "", err
	}

	noAddress := !w.internal && len(lb.FloatingIPs) == 0 && time.Since(lb.CreatedAt) > l.opts.StuckAfter
	switch {
	case lb.ProvisioningStatus == manageit.LoadBalancerError:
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

	// The address is allocated first and bound once the load balancer is up.
	if !w.internal && lb.FloatingIPs[0].FixedIPAddress == "" {
		if l.pendingFor(lb.ID+"/address", true) > l.opts.StuckAfter/6 {
			l.pendingFor(lb.ID+"/address", false)
			return false, "the public address to be bound", l.poke(ctx, lb, lb.Description)
		}
		return false, "the public address to be bound", nil
	}
	// The mark is in place before the address is given out. A refusal to write it
	// is returned, so that it is counted.
	if description := describe(cluster, service, tag{internal: w.internal, served: true}); lb.Description != description {
		_, err := l.cloud.API.LoadBalancers.Update(ctx, l.cloud.Project, lb.ID, manageit.LoadBalancerUpdateRequest{Description: &description})
		return false, "the description", err
	}
	return true, "", nil
}

// refuseRecreation refuses a setting that only another load balancer could
// have. Replacing it would release the address for good, and the new one may be
// refused, so that is left to whoever owns the Service.
func (l *loadBalancers) refuseRecreation(ctx context.Context, service *v1.Service, w *wish, mark tag, marked bool, lb *manageit.LoadBalancer) error {
	changed := ""
	if w.internal != mark.internal && (marked || w.internal) {
		changed = AnnotationInternal
	}
	vip := ""
	if lb.VIPSubnet != nil {
		vip = lb.VIPSubnet.ID
	}
	switch {
	case w.subnet != "":
		subnet, err := l.annotatedSubnet(ctx, w)
		if err != nil {
			return err
		}
		if subnet != vip {
			changed = AnnotationSubnet
		}
	case w.network != "":
		if _, err := l.annotatedSubnet(ctx, w); err != nil {
			return err
		}
		_, networkOf, err := l.subnets(ctx)
		if err != nil {
			return err
		}
		if networkOf[vip] != w.network {
			changed = AnnotationNetwork
		}
	}
	if changed == "" {
		return nil
	}
	err := fmt.Errorf("%s cannot be changed on load balancer %s: restore it, or delete and recreate the Service, which gives it a new address", changed, lb.ID)
	l.recorder.Event(service, v1.EventTypeWarning, "RecreationNeeded", err.Error())
	return err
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
	if w.internal || w.proxyProtocol != "" {
		// Otherwise kube-proxy takes the address as a node's own: the load
		// balancer's private address would be bound on every node, and cluster
		// traffic would skip the load balancer and its PROXY header.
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
		Description: describe(cluster, service, tag{internal: w.internal}),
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
