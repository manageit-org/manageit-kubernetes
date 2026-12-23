package ccm

import (
	"context"
	"fmt"
	"slices"
	"strings"

	manageit "github.com/manageit-org/manageit-cloud-go"
)

type change struct {
	what  string
	apply func() error
}

// nextChange returns the first difference between the load balancer and what
// the Service wants, or nil. Only listeners and pools carrying the load
// balancer's name are touched.
func (l *loadBalancers) nextChange(ctx context.Context, name string, w *wish, backends []backend, lb *manageit.LoadBalancer) (*change, error) {
	api, project := l.cloud.API, l.cloud.Project
	prefix := name + "-"
	listeners, pools := map[string]manageit.Listener{}, map[string]manageit.Pool{}
	wanted := map[string]portWish{}
	for _, p := range w.ports {
		wanted[prefix+p.key()] = p
	}

	deleteListener := func(listener manageit.Listener) *change {
		return &change{"removing listener " + listener.Name, func() error {
			return api.Listeners.Delete(ctx, project, lb.ID, listener.ID)
		}}
	}
	deletePool := func(pool manageit.Pool) *change {
		return &change{"removing pool " + pool.Name, func() error {
			return api.Pools.Delete(ctx, project, lb.ID, pool.ID)
		}}
	}

	for _, listener := range lb.Listeners {
		ours := strings.HasPrefix(listener.Name, prefix)
		if ours {
			if _, ok := wanted[listener.Name]; !ok {
				return deleteListener(listener), nil
			}
			listeners[listener.Name] = listener
			continue
		}
		for _, p := range w.ports {
			if strings.EqualFold(listener.Protocol, p.protocol) && listener.ProtocolPort == p.port {
				return nil, fmt.Errorf("listener %s, which this controller did not make, holds %s port %d", listener.ID, p.protocol, p.port)
			}
		}
	}
	for _, pool := range lb.Pools {
		if !strings.HasPrefix(pool.Name, prefix) {
			continue
		}
		if _, ok := wanted[pool.Name]; !ok {
			return deletePool(pool), nil
		}
		pools[pool.Name] = pool
	}

	for _, p := range w.ports {
		child := prefix + p.key()
		listener, hasListener := listeners[child]
		pool, hasPool := pools[child]

		// A pool's protocol cannot change, and a listener cannot be given
		// another pool, so both are made anew.
		if hasPool && pool.Protocol != w.poolProtocol(p) {
			if hasListener {
				return deleteListener(listener), nil
			}
			return deletePool(pool), nil
		}
		if !hasPool {
			if hasListener {
				return deleteListener(listener), nil
			}
			return &change{"adding pool " + child, func() error {
				_, err := api.Pools.Create(ctx, project, lb.ID, manageit.PoolCreateRequest{Name: child, Protocol: w.poolProtocol(p), Algorithm: w.algorithm})
				return err
			}}, nil
		}
		if pool.Algorithm != w.algorithm {
			return &change{"changing the algorithm of " + child, func() error {
				_, err := api.Pools.Update(ctx, project, lb.ID, pool.ID, manageit.PoolUpdateRequest{Algorithm: &w.algorithm})
				return err
			}}, nil
		}

		if next := l.memberChange(ctx, lb, pool, p, backends); next != nil {
			return next, nil
		}

		switch monitor := pool.HealthMonitor; {
		case monitor == nil || monitor.ID == "":
			return &change{"adding the health check of " + child, func() error {
				s := monitorSpec(p)
				_, err := api.HealthMonitors.Create(ctx, project, lb.ID, pool.ID, manageit.HealthMonitorCreateRequest{
					Type: s.Type, Delay: s.Delay, Timeout: s.Timeout, MaxRetries: s.MaxRetries, MaxRetriesDown: s.MaxRetriesDown,
				})
				return err
			}}, nil
		case monitor.Type != monitorType(p):
			return &change{"removing the health check of " + child, func() error {
				return api.HealthMonitors.Delete(ctx, project, lb.ID, pool.ID)
			}}, nil
		}

		// Last, so that traffic only arrives once the pool is complete.
		if !hasListener {
			return &change{"adding listener " + child, func() error {
				_, err := api.Listeners.Create(ctx, project, lb.ID, manageit.ListenerCreateRequest{Name: child, Protocol: p.protocol, ProtocolPort: p.port, DefaultPool: pool.ID})
				return err
			}}, nil
		}
	}
	return nil, nil
}

// memberChange returns the first difference between the pool's members and the
// nodes, or nil.
func (l *loadBalancers) memberChange(ctx context.Context, lb *manageit.LoadBalancer, pool manageit.Pool, p portWish, backends []backend) *change {
	api, project := l.cloud.API, l.cloud.Project
	// Members are added before stale ones go, so the pool never empties.
	for _, b := range backends {
		if !slices.ContainsFunc(pool.Members, func(m manageit.Member) bool { return m.Address == b.address && m.ProtocolPort == p.nodePort }) {
			return &change{"adding member " + b.name + " to " + pool.Name, func() error {
				_, err := api.Members.Create(ctx, project, lb.ID, pool.ID, manageit.MemberCreateRequest{Name: b.name, Address: b.address, ProtocolPort: p.nodePort, Subnet: b.subnet})
				return err
			}}
		}
	}
	// With no node at all the members stay: the checks take care of them.
	for _, member := range pool.Members {
		if len(backends) > 0 && (member.ProtocolPort != p.nodePort || !slices.ContainsFunc(backends, func(b backend) bool { return b.address == member.Address })) {
			return &change{"removing member " + member.Address + " from " + pool.Name, func() error {
				return api.Members.Delete(ctx, project, lb.ID, pool.ID, member.ID)
			}}
		}
	}
	return nil
}
