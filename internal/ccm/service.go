package ccm

import (
	"cmp"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	manageit "github.com/manageit-org/manageit-cloud-go"
	v1 "k8s.io/api/core/v1"
)

// The annotations of a Service of type LoadBalancer.
const (
	annotationPrefix = "service.beta.kubernetes.io/manageit-"
	// "true" gives the load balancer no public address.
	AnnotationInternal = annotationPrefix + "internal-only"
	// The load balancer plan, by name or ID. Applied at creation only.
	AnnotationPlan = annotationPrefix + "plan"
	// The subnet, or the network, the load balancer's own address is on.
	AnnotationSubnet  = annotationPrefix + "subnet-id"
	AnnotationNetwork = annotationPrefix + "network-id"
	// The subnet the node addresses are on, if several contain them.
	AnnotationMemberSubnet = annotationPrefix + "member-subnet-id"
	// "true" or "v1" for PROXY protocol version 1, "v2" for version 2.
	AnnotationProxyProtocol = annotationPrefix + "proxy-protocol"
	// "round-robin" (default), "least-connections" or "source-ip".
	AnnotationAlgorithm = annotationPrefix + "algorithm"
)

var algorithms = map[string]string{
	"round-robin":       "ROUND_ROBIN",
	"least-connections": "LEAST_CONNECTIONS",
	"source-ip":         "SOURCE_IP",
}

// wish is what a Service asks of its load balancer.
type wish struct {
	internal      bool
	plan          string
	subnet        string
	network       string
	memberSubnet  string
	proxyProtocol string
	algorithm     string
	ports         []portWish
}

type portWish struct {
	// protocol is "TCP" or "UDP".
	protocol string
	port     int
	nodePort int
}

// key names the listener and the pool of a port.
func (p portWish) key() string { return fmt.Sprintf("%s-%d", strings.ToLower(p.protocol), p.port) }

func (w *wish) poolProtocol(p portWish) string {
	if w.proxyProtocol != "" && p.protocol == "TCP" {
		return w.proxyProtocol
	}
	return p.protocol
}

func monitorType(p portWish) string {
	if p.protocol == "UDP" {
		return "UDP-CONNECT"
	}
	return "TCP"
}

// parse reads a Service, refusing what the load balancer cannot do rather than
// doing something less than asked.
func parse(service *v1.Service) (*wish, error) {
	w := &wish{algorithm: "ROUND_ROBIN"}
	if service.Spec.SessionAffinity == v1.ServiceAffinityClientIP {
		w.algorithm = "SOURCE_IP"
	}
	for key, value := range service.Annotations {
		if !strings.HasPrefix(key, annotationPrefix) {
			continue
		}
		value = strings.TrimSpace(value)
		switch key {
		case AnnotationInternal:
			switch value {
			case "true":
				w.internal = true
			case "false", "":
			default:
				return nil, fmt.Errorf(`%s must be "true" or "false", not %q`, key, value)
			}
		case AnnotationPlan:
			w.plan = value
		case AnnotationSubnet:
			w.subnet = value
		case AnnotationNetwork:
			w.network = value
		case AnnotationMemberSubnet:
			w.memberSubnet = value
		case AnnotationProxyProtocol:
			switch value {
			case "true", "v1":
				w.proxyProtocol = "PROXY"
			case "v2":
				w.proxyProtocol = "PROXYV2"
			case "false", "":
			default:
				return nil, fmt.Errorf(`%s must be "true", "v1", "v2" or "false", not %q`, key, value)
			}
		case AnnotationAlgorithm:
			algorithm, ok := algorithms[value]
			if !ok {
				return nil, fmt.Errorf("%s must be round-robin, least-connections or source-ip, not %q", key, value)
			}
			w.algorithm = algorithm
		default:
			// A misspelled "internal" must not publish a service.
			return nil, fmt.Errorf("unknown annotation %s", key)
		}
	}
	if w.subnet != "" && w.network != "" {
		return nil, fmt.Errorf("set only one of %s and %s", AnnotationSubnet, AnnotationNetwork)
	}

	ranges := service.Spec.LoadBalancerSourceRanges
	if value := service.Annotations[v1.AnnotationLoadBalancerSourceRangesKey]; len(ranges) == 0 && strings.TrimSpace(value) != "" {
		ranges = strings.Split(value, ",")
	}
	for _, r := range ranges {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(r))
		if err != nil || prefix.Bits() != 0 {
			return nil, fmt.Errorf("loadBalancerSourceRanges is not supported: the load balancer cannot restrict clients, so %q would be ignored", r)
		}
	}
	if service.Spec.LoadBalancerIP != "" {
		return nil, fmt.Errorf("spec.loadBalancerIP is not supported")
	}
	if families := service.Spec.IPFamilies; len(families) > 0 && !slices.Contains(families, v1.IPv4Protocol) {
		return nil, fmt.Errorf("only IPv4 services are supported")
	}

	local := service.Spec.ExternalTrafficPolicy == v1.ServiceExternalTrafficPolicyLocal
	for _, p := range service.Spec.Ports {
		port := portWish{port: int(p.Port), nodePort: int(p.NodePort)}
		switch cmp.Or(p.Protocol, v1.ProtocolTCP) {
		case v1.ProtocolTCP:
			port.protocol = "TCP"
		case v1.ProtocolUDP:
			port.protocol = "UDP"
			if local {
				// Nodes without an endpoint drop the check unanswered, which
				// looks healthy, and traffic sent to them is lost.
				return nil, fmt.Errorf("externalTrafficPolicy Local is not supported for UDP: use Cluster")
			}
		default:
			return nil, fmt.Errorf("protocol %s is not supported", p.Protocol)
		}
		if port.nodePort == 0 {
			return nil, fmt.Errorf("port %d has no node port: allocateLoadBalancerNodePorts must not be disabled", p.Port)
		}
		w.ports = append(w.ports, port)
	}
	if len(w.ports) == 0 {
		return nil, fmt.Errorf("the service has no ports")
	}
	slices.SortFunc(w.ports, func(a, b portWish) int { return cmp.Compare(a.key(), b.key()) })
	return w, nil
}

// backend is one node as a member of the pools.
type backend struct {
	name    string
	address string
	// subnet is the ID of the private subnet the address is on, if any.
	subnet string
}

func subnetContains(subnet manageit.Subnet, address netip.Addr) bool {
	prefix, err := netip.ParsePrefix(subnet.CIDR)
	return err == nil && prefix.Contains(address)
}

// memberWish is all a node update goes by. Nothing else about the Service can
// stop its members being brought up to date, an annotation this version does
// not know included.
func memberWish(service *v1.Service) *wish {
	w := &wish{memberSubnet: strings.TrimSpace(service.Annotations[AnnotationMemberSubnet])}
	for _, p := range service.Spec.Ports {
		protocol := cmp.Or(p.Protocol, v1.ProtocolTCP)
		if (protocol == v1.ProtocolTCP || protocol == v1.ProtocolUDP) && p.NodePort != 0 {
			w.ports = append(w.ports, portWish{protocol: string(protocol), port: int(p.Port), nodePort: int(p.NodePort)})
		}
	}
	return w
}
