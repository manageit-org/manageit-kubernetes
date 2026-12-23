package cloud

import (
	"context"
	"sync"
	"time"
)

// Cached shares one copy of a value among its callers. Callers say how old the
// copy may be; those that arrive while it is being fetched wait for that fetch
// instead of starting their own, so many waiters cost one request.
type Cached[T any] struct {
	mu    sync.Mutex
	at    time.Time
	value T
}

// Get returns the value if its fetch started at notBefore or later, and
// fetches it otherwise. Errors are not remembered. The result is shared: do not
// modify it.
func (c *Cached[T]) Get(ctx context.Context, notBefore time.Time, fetch func(context.Context) (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.at.IsZero() && !c.at.Before(notBefore) {
		return c.value, nil
	}
	started := time.Now()
	value, err := fetch(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	c.value, c.at = value, started
	return value, nil
}
