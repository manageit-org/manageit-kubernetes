// Package ccm is the ManageIT Cloud provider of the Kubernetes cloud
// controller manager: nodes and load balancers. There are no routes.
package ccm

import (
	"context"
	"sync"
	"time"

	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	cloudprovider "k8s.io/cloud-provider"
)

// ProviderName is the name of the provider and the scheme of provider IDs.
const ProviderName = "manageit"

// Options tunes the waiting of the load balancer reconciliation.
type Options struct {
	// DefaultPlan is the load balancer plan, by name or ID, of Services that
	// name none. Empty means the cheapest.
	DefaultPlan string
	// Budget is how long one reconciliation waits before it gives its worker
	// back and asks to be run again.
	Budget time.Duration
	// StuckAfter is how long a load balancer may stay in a changing state, or
	// without the public address it was created with, before something is done.
	StuckAfter time.Duration
}

// Provider implements cloudprovider.Interface.
type Provider struct {
	instances     *instances
	loadBalancers *loadBalancers
}

var _ cloudprovider.Interface = (*Provider)(nil)

// New returns the provider of one project.
func New(c *cloud.Cloud, opts Options) *Provider {
	if opts.Budget <= 0 {
		opts.Budget = 90 * time.Second
	}
	if opts.StuckAfter <= 0 {
		opts.StuckAfter = 3 * time.Minute
	}
	i := &instances{cloud: c}
	return &Provider{
		instances: i,
		loadBalancers: &loadBalancers{
			cloud: c, opts: opts, recorder: &record.FakeRecorder{},
			locks: map[string]*sync.Mutex{}, seen: map[string]time.Time{}, recreated: map[string]int{}, ports: map[string][]portWish{},
		},
	}
}

// Initialize starts reporting events.
func (p *Provider) Initialize(builder cloudprovider.ControllerClientBuilder, stop <-chan struct{}) {
	client := builder.ClientOrDie("manageit-cloud-provider")
	broadcaster := record.NewBroadcaster(record.WithContext(context.Background()))
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: client.CoreV1().Events("")})
	p.loadBalancers.recorder = broadcaster.NewRecorder(scheme.Scheme, v1.EventSource{Component: "manageit-cloud-controller-manager"})
	go func() {
		<-stop
		broadcaster.Shutdown()
	}()
}

// LoadBalancer returns the load balancer support.
func (p *Provider) LoadBalancer() (cloudprovider.LoadBalancer, bool) { return p.loadBalancers, true }

// InstancesV2 returns the node support.
func (p *Provider) InstancesV2() (cloudprovider.InstancesV2, bool) { return p.instances, true }

// Instances is replaced by InstancesV2.
func (p *Provider) Instances() (cloudprovider.Instances, bool) { return nil, false }

// Zones is not supported: the platform has regions without zones.
func (p *Provider) Zones() (cloudprovider.Zones, bool) { return nil, false }

// Clusters is not supported.
func (p *Provider) Clusters() (cloudprovider.Clusters, bool) { return nil, false }

// Routes is not supported: the network plugin routes pod traffic.
func (p *Provider) Routes() (cloudprovider.Routes, bool) { return nil, false }

// ProviderName returns "manageit".
func (p *Provider) ProviderName() string { return ProviderName }

// HasClusterID is true: load balancers carry the cluster name.
func (p *Provider) HasClusterID() bool { return true }
