package cloud

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"

	manageit "github.com/manageit-org/manageit-cloud-go"
)

// How many used up idempotency keys are stepped over.
const maxKeys = 5

// ErrStaleReplay means the API kept answering a create with an earlier answer
// about a resource that no longer exists.
var ErrStaleReplay = errors.New("the API repeated an earlier answer about a resource that is gone")

// Key derives an idempotency key from what is being created, so that a create
// repeated after a lost answer, or after a restart, is recognised. attempt
// steps past a key that has been used up.
func (c *Cloud) Key(attempt int, parts ...string) manageit.RequestOption {
	sum := sha256.Sum256([]byte(strings.Join(append([]string{c.Project, strconv.Itoa(attempt)}, parts...), "\x00")))
	return manageit.WithIdempotencyKey(hex.EncodeToString(sum[:]))
}

// Create runs a keyed create until it yields a resource that exists. get reads
// what post returned. find looks the resource up by name or tag, returning nil
// if there is none: a key is left behind when the API no longer knows what
// became of its request, and that request may well have been carried out.
func Create[T any](find func() (*T, error), post func(attempt int) (*T, error), get func(*T) (*T, error)) (*T, error) {
	var last error
	for attempt := range maxKeys {
		made, err := post(attempt)
		if err != nil {
			if forgotten(err) {
				found, ferr := find()
				if ferr != nil {
					return nil, &AfterCreateError{Err: ferr}
				}
				if found != nil {
					return found, nil
				}
				last = err
				continue
			}
			return nil, err
		}
		found, err := get(made)
		if manageit.IsNotFound(err) {
			last = ErrStaleReplay
			continue
		}
		if err != nil {
			return nil, &AfterCreateError{Err: err}
		}
		return found, nil
	}
	return nil, last
}

// forgotten reports a refusal saying that the outcome of the first request with
// the key will never be known.
func forgotten(err error) bool {
	var api *manageit.APIError
	return errors.As(err, &api) && api.StatusCode == http.StatusConflict && api.OutcomeUnknown && api.RetryAfter == 0
}

// AfterCreateError is a failure to read something that was just created.
type AfterCreateError struct{ Err error }

func (e *AfterCreateError) Error() string { return "reading what was just created: " + e.Err.Error() }

// Unwrap returns the cause.
func (e *AfterCreateError) Unwrap() error { return e.Err }
