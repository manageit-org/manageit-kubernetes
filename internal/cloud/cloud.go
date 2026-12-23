// Package cloud is the access to the ManageIT Cloud API shared by the CSI
// driver and the cloud controller manager: one project, a request budget, and
// short lived shared copies of the lists both need.
package cloud

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
	"golang.org/x/time/rate"
)

// The environment variables both binaries read.
const (
	EnvToken     = "MANAGEIT_TOKEN"
	EnvProject   = "MANAGEIT_PROJECT"
	EnvAPIURL    = "MANAGEIT_API_URL"
	EnvRateLimit = "MANAGEIT_REQUESTS_PER_MINUTE"
)

// DefaultRequestsPerMinute is what one process allows itself. The API's limit
// of 120 a minute is per account, so the controller manager, the CSI
// controller and everything else the customer runs share it.
const DefaultRequestsPerMinute = 40

// Config says which project to work on and how.
type Config struct {
	Token   string
	Project string
	// BaseURL ends in /api/v1. Empty means the public API.
	BaseURL string
	// RequestsPerMinute limits this process. Zero means the default, a negative
	// number no limit.
	RequestsPerMinute int
	UserAgent         string
	// PollInterval is how often to look again at something that is changing.
	PollInterval time.Duration
	// Options are passed on to the API client.
	Options []manageit.Option
}

// ConfigFromEnv reads the configuration of the environment.
func ConfigFromEnv() (Config, error) {
	cfg := Config{
		Token:   strings.TrimSpace(os.Getenv(EnvToken)),
		Project: strings.TrimSpace(os.Getenv(EnvProject)),
		BaseURL: strings.TrimSpace(os.Getenv(EnvAPIURL)),
	}
	if value := strings.TrimSpace(os.Getenv(EnvRateLimit)); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil {
			return cfg, fmt.Errorf("%s: %w", EnvRateLimit, err)
		}
		cfg.RequestsPerMinute = n
	}
	return cfg, nil
}

var idPattern = regexp.MustCompile(`^[0-9A-Za-z_-]+$`)

// ValidID reports whether a string can be the ID of an API resource.
func ValidID(id string) bool { return idPattern.MatchString(id) }

// Cloud is one project of the account.
type Cloud struct {
	API     *manageit.Client
	Project string
	// Poll is how often to look again at something that is changing.
	Poll time.Duration

	servers   Cached[[]manageit.Server]
	volumes   Cached[[]manageit.Volume]
	snapshots Cached[[]manageit.Snapshot]
	networks  Cached[[]manageit.Network]
	routers   Cached[[]manageit.Router]
}

// New returns the access to a project. It sends nothing: call Verify.
func New(cfg Config) (*Cloud, error) {
	if cfg.Token == "" {
		return nil, fmt.Errorf("%s is not set", EnvToken)
	}
	if !ValidID(cfg.Project) {
		return nil, fmt.Errorf("%s is not set to a project ID", EnvProject)
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 3 * time.Second
	}

	perMinute := cfg.RequestsPerMinute
	if perMinute == 0 {
		perMinute = DefaultRequestsPerMinute
	}
	transport := http.DefaultTransport
	if perMinute > 0 {
		transport = &limited{next: transport, limiter: rate.NewLimiter(rate.Limit(float64(perMinute)/60), max(1, perMinute/3))}
	}

	opts := []manageit.Option{
		manageit.WithHTTPClient(&http.Client{Transport: transport, Timeout: 90 * time.Second}),
		manageit.WithPollInterval(cfg.PollInterval),
	}
	if cfg.UserAgent != "" {
		opts = append(opts, manageit.WithUserAgent(cfg.UserAgent))
	}
	if cfg.BaseURL != "" {
		opts = append(opts, manageit.WithBaseURL(cfg.BaseURL))
	}
	api, err := manageit.NewClient(cfg.Token, append(opts, cfg.Options...)...)
	if err != nil {
		return nil, err
	}
	return &Cloud{API: api, Project: cfg.Project, Poll: cfg.PollInterval}, nil
}

type limited struct {
	next    http.RoundTripper
	limiter *rate.Limiter
}

func (l *limited) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := l.limiter.Wait(req.Context()); err != nil {
		return nil, err
	}
	return l.next.RoundTrip(req)
}

// Verify proves that the token, the project and the address belong together.
// Both binaries refuse to run without it, so that a mistake in any of the
// three is never read as "the nodes and volumes are gone".
func (c *Cloud) Verify(ctx context.Context) error {
	project, err := c.API.Projects.Get(ctx, c.Project)
	if err != nil {
		return fmt.Errorf("checking access to project %s: %w", c.Project, err)
	}
	if project.ID != c.Project {
		return errors.New("checking access to the project: the API answered with another project; is the API address right?")
	}
	return nil
}

// Servers returns the project's servers as they were at notBefore or later,
// without their passwords.
func (c *Cloud) Servers(ctx context.Context, notBefore time.Time) ([]manageit.Server, error) {
	return c.servers.Get(ctx, notBefore, func(ctx context.Context) ([]manageit.Server, error) {
		servers, err := c.API.Servers.List(ctx, c.Project)
		for i := range servers {
			servers[i].Password = manageit.Secret{}
		}
		return servers, err
	})
}

// Volumes returns the project's volumes as they were at notBefore or later.
func (c *Cloud) Volumes(ctx context.Context, notBefore time.Time) ([]manageit.Volume, error) {
	return c.volumes.Get(ctx, notBefore, func(ctx context.Context) ([]manageit.Volume, error) {
		return c.API.Volumes.List(ctx, c.Project)
	})
}

// Snapshots returns the project's snapshots as they were at notBefore or later.
func (c *Cloud) Snapshots(ctx context.Context, notBefore time.Time) ([]manageit.Snapshot, error) {
	return c.snapshots.Get(ctx, notBefore, func(ctx context.Context) ([]manageit.Snapshot, error) {
		return c.API.Snapshots.List(ctx, c.Project, manageit.SnapshotListOptions{})
	})
}

// Networks returns the project's private networks with their subnets.
func (c *Cloud) Networks(ctx context.Context, notBefore time.Time) ([]manageit.Network, error) {
	return c.networks.Get(ctx, notBefore, func(ctx context.Context) ([]manageit.Network, error) {
		return c.API.Networks.List(ctx, c.Project)
	})
}

// Routers returns the project's routers with their subnets.
func (c *Cloud) Routers(ctx context.Context, notBefore time.Time) ([]manageit.Router, error) {
	return c.routers.Get(ctx, notBefore, func(ctx context.Context) ([]manageit.Router, error) {
		return c.API.Routers.List(ctx, c.Project)
	})
}

// Sleep waits for d or for the end of ctx.
func Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
