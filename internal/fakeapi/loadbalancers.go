package fakeapi

import (
	"fmt"
	"net/http"
	"slices"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
)

// change locks the load balancer until it has settled.
func (s *Server) change(lb *manageit.LoadBalancer) {
	delete(s.stale, lb.ID)
	if lb.ProvisioningStatus == manageit.LoadBalancerActive {
		lb.ProvisioningStatus = manageit.LoadBalancerPendingUpdate
	}
	s.later(lb.ID, func() {
		lb.ProvisioningStatus = manageit.LoadBalancerActive
		for i := range lb.FloatingIPs {
			lb.FloatingIPs[i].FixedIPAddress = lb.VIPAddress
		}
	})
}

func (s *Server) newPool(spec manageit.PoolSpec) manageit.Pool {
	pool := manageit.Pool{ID: s.id("pol"), Name: spec.Name, Protocol: spec.Protocol, Algorithm: spec.Algorithm, Members: []manageit.Member{}}
	for _, m := range spec.Members {
		pool.Members = append(pool.Members, manageit.Member{ID: s.id("mem"), Name: m.Name, Address: m.Address, ProtocolPort: m.ProtocolPort})
	}
	if h := spec.HealthMonitor; h != nil {
		pool.HealthMonitor = &manageit.HealthMonitor{ID: s.id("hmn"), Type: h.Type, Delay: h.Delay, Timeout: h.Timeout, MaxRetries: h.MaxRetries}
	}
	return pool
}

func (s *Server) loadBalancers(method string, rest []string, body []byte) (int, any) {
	if len(rest) == 0 {
		if method == http.MethodGet {
			return http.StatusOK, all(s.LBs)
		}
		return s.createLoadBalancer(body)
	}
	i := slices.IndexFunc(s.LBs, func(o *manageit.LoadBalancer) bool { return o.ID == rest[0] })
	if i < 0 {
		return http.StatusNotFound, notFound
	}
	lb := s.LBs[i]
	if method == http.MethodGet {
		return http.StatusOK, lb
	}
	// A stale one is finished in reality, whatever its record says.
	busy := !s.stale[lb.ID] && lb.ProvisioningStatus != manageit.LoadBalancerActive && lb.ProvisioningStatus != manageit.LoadBalancerError
	if len(rest) == 1 {
		switch method {
		case http.MethodDelete:
			if busy {
				return http.StatusConflict, "The resource is busy."
			}
			s.LBs = slices.Delete(s.LBs, i, i+1)
			delete(s.pending, lb.ID)
			return http.StatusNoContent, nil
		case http.MethodPatch:
			req := decode[manageit.LoadBalancerUpdateRequest](body)
			if req.Description != nil {
				lb.Description = *req.Description
			}
			// Re-reading it also finishes what was left unfinished.
			s.change(lb)
			return http.StatusOK, lb
		}
	}
	if busy || lb.ProvisioningStatus == manageit.LoadBalancerError {
		return http.StatusConflict, "The resource is busy."
	}
	done := func(status int, value any) (int, any) {
		s.change(lb)
		return status, value
	}

	switch rest[1] {
	case "listeners":
		if method == http.MethodPost {
			req := decode[manageit.ListenerCreateRequest](body)
			if slices.ContainsFunc(lb.Listeners, func(l manageit.Listener) bool {
				return l.Protocol == req.Protocol && l.ProtocolPort == req.ProtocolPort
			}) {
				return http.StatusConflict, "Another listener uses this port."
			}
			listener := manageit.Listener{ID: s.id("lsn"), Name: req.Name, Protocol: req.Protocol, ProtocolPort: req.ProtocolPort, DefaultPoolID: req.DefaultPool}
			lb.Listeners = append(lb.Listeners, listener)
			return done(http.StatusAccepted, listener)
		}
		lb.Listeners = slices.DeleteFunc(lb.Listeners, func(l manageit.Listener) bool { return l.ID == rest[2] })
		return done(http.StatusNoContent, nil)
	case "pools":
		if len(rest) == 2 {
			req := decode[manageit.PoolCreateRequest](body)
			pool := s.newPool(manageit.PoolSpec{Name: req.Name, Protocol: req.Protocol, Algorithm: req.Algorithm})
			lb.Pools = append(lb.Pools, pool)
			return done(http.StatusAccepted, pool)
		}
		j := slices.IndexFunc(lb.Pools, func(p manageit.Pool) bool { return p.ID == rest[2] })
		if j < 0 {
			return http.StatusNotFound, notFound
		}
		pool := &lb.Pools[j]
		if len(rest) == 3 {
			if method == http.MethodDelete {
				lb.Pools = slices.Delete(lb.Pools, j, j+1)
				return done(http.StatusNoContent, nil)
			}
			if req := decode[manageit.PoolUpdateRequest](body); req.Algorithm != nil {
				pool.Algorithm = *req.Algorithm
			}
			return done(http.StatusOK, *pool)
		}
		switch rest[3] {
		case "members":
			if method == http.MethodPost {
				req := decode[manageit.MemberCreateRequest](body)
				if slices.ContainsFunc(pool.Members, func(m manageit.Member) bool { return m.Address == req.Address && m.ProtocolPort == req.ProtocolPort }) {
					return http.StatusConflict, "That member exists."
				}
				member := manageit.Member{ID: s.id("mem"), Name: req.Name, Address: req.Address, ProtocolPort: req.ProtocolPort}
				pool.Members = append(pool.Members, member)
				s.MemberSubnets[member.Address] = req.Subnet
				return done(http.StatusAccepted, member)
			}
			pool.Members = slices.DeleteFunc(pool.Members, func(m manageit.Member) bool { return m.ID == rest[4] })
			return done(http.StatusNoContent, nil)
		case "health-monitor":
			if method == http.MethodPost {
				req := decode[manageit.HealthMonitorCreateRequest](body)
				pool.HealthMonitor = &manageit.HealthMonitor{ID: s.id("hmn"), Type: req.Type, Delay: req.Delay, Timeout: req.Timeout}
				return done(http.StatusAccepted, *pool.HealthMonitor)
			}
			pool.HealthMonitor = nil
			return done(http.StatusNoContent, nil)
		}
	}
	return http.StatusNotFound, notFound
}

func (s *Server) createLoadBalancer(body []byte) (int, any) {
	req := decode[manageit.LoadBalancerCreateRequest](body)
	id := s.id("lbs")
	lb := &manageit.LoadBalancer{
		ID: id, Name: req.Name, Description: req.Description, ProvisioningStatus: manageit.LoadBalancerPendingCreate,
		VIPAddress: fmt.Sprintf("10.0.0.%d", s.next%250+1), CreatedAt: time.Now(),
		Listeners: []manageit.Listener{}, Pools: []manageit.Pool{}, FloatingIPs: []manageit.FloatingIP{},
	}
	for i, f := range s.Flavors {
		if f.ID == req.Flavor {
			lb.Flavor = &s.Flavors[i]
		}
	}
	for _, spec := range req.Listeners {
		listener := manageit.Listener{ID: s.id("lsn"), Name: spec.Name, Protocol: spec.Protocol, ProtocolPort: spec.ProtocolPort}
		if spec.DefaultPool != nil {
			pool := s.newPool(*spec.DefaultPool)
			listener.DefaultPoolID = pool.ID
			lb.Pools = append(lb.Pools, pool)
		}
		lb.Listeners = append(lb.Listeners, listener)
	}
	if req.Subnet != "" {
		lb.VIPSubnet = &manageit.Ref{ID: req.Subnet}
	}
	s.LBs = append(s.LBs, lb)
	s.Subnets[id] = req.Subnet
	if req.IPv4 {
		if s.NoPublicIP > 0 {
			// The load balancer stays, never polled again.
			s.NoPublicIP--
			s.stale[id] = true
			return http.StatusUnprocessableEntity, "This project has reached its quota."
		}
		lb.FloatingIPs = []manageit.FloatingIP{{ID: s.id("fip"), Address: fmt.Sprintf("203.0.113.%d", s.next%250+1)}}
	}
	s.change(lb)
	return http.StatusAccepted, lb
}
