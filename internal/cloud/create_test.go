package cloud

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	manageit "github.com/manageit-org/manageit-cloud-go"
)

type thing struct{ id string }

var (
	notFound  = &manageit.APIError{StatusCode: http.StatusNotFound, Message: "The resource was not found."}
	lostTrack = &manageit.APIError{StatusCode: http.StatusConflict, Code: manageit.CodeIdempotencyOutcomeUnknown, OutcomeUnknown: true}
)

func nothing() (*thing, error)      { return nil, nil }
func read(t *thing) (*thing, error) { return t, nil }
func made(int) (*thing, error)      { return &thing{"new"}, nil }
func forgot(int) (*thing, error)    { return nil, lostTrack }
func gone(*thing) (*thing, error)   { return nil, notFound }
func unsure(*thing) (*thing, error) { return nil, errors.New("connection reset") }
func cannotLook() (*thing, error)   { return nil, errors.New("connection reset") }
func thereAlready() (*thing, error) { return &thing{"old"}, nil }
func refused(int) (*thing, error) {
	return nil, &manageit.APIError{StatusCode: http.StatusPaymentRequired}
}
func stillRunning(int) (*thing, error) {
	return nil, &manageit.APIError{StatusCode: http.StatusConflict, OutcomeUnknown: true, RetryAfter: 1}
}

func TestCreate(t *testing.T) {
	attempts := func(post func(int) (*thing, error), n *int) func(int) (*thing, error) {
		return func(attempt int) (*thing, error) {
			if attempt != *n {
				t.Fatalf("attempt %d after %d", attempt, *n)
			}
			*n++
			return post(attempt)
		}
	}
	var after *AfterCreateError
	tests := []struct {
		name  string
		find  func() (*thing, error)
		post  func(int) (*thing, error)
		get   func(*thing) (*thing, error)
		want  string
		posts int
		err   func(error) bool
	}{
		{name: "made", find: nothing, post: made, get: read, want: "new", posts: 1},
		{name: "a refusal is not repeated", find: nothing, post: refused, get: read, posts: 1, err: manageit.IsInsufficientCredit},
		{name: "one still running is left alone", find: cannotLook, post: stillRunning, get: read, posts: 1, err: manageit.IsOutcomeUnknown},
		{name: "forgotten, but there", find: thereAlready, post: forgot, get: read, want: "old", posts: 1},
		{name: "forgotten and unfindable", find: cannotLook, post: forgot, get: read, posts: 1, err: func(err error) bool { return errors.As(err, &after) }},
		{name: "forgotten every time", find: nothing, post: forgot, get: read, posts: maxKeys, err: manageit.IsOutcomeUnknown},
		{name: "an answer about something gone", find: nothing, post: made, get: gone, posts: maxKeys, err: func(err error) bool { return errors.Is(err, ErrStaleReplay) }},
		{name: "made but unreadable", find: nothing, post: made, get: unsure, posts: 1, err: func(err error) bool { return errors.As(err, &after) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			posts := 0
			got, err := Create(tt.find, attempts(tt.post, &posts), tt.get)
			if posts != tt.posts {
				t.Fatal("posts", posts)
			}
			if tt.err != nil && (err == nil || !tt.err(err)) {
				t.Fatal("error", err)
			}
			if tt.err == nil && (err != nil || got.id != tt.want) {
				t.Fatal(got, err)
			}
		})
	}
}

// The key must be the same after a restart and differ for anything else.
func TestKey(t *testing.T) {
	var sent string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent = r.Header.Get("Idempotency-Key")
		_, _ = w.Write([]byte(`{"data":{"id":"v"}}`))
	}))
	defer api.Close()
	key := func(project string, attempt int, parts ...string) string {
		c, err := New(Config{Token: "t", Project: project, BaseURL: api.URL + "/api/v1", RequestsPerMinute: -1})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.API.Volumes.Create(context.Background(), project, manageit.VolumeCreateRequest{}, c.Key(attempt, parts...)); err != nil {
			t.Fatal(err)
		}
		return sent
	}
	first := key("p", 0, "volume", "a")
	if first == "" || len(first) > 255 || key("p", 0, "volume", "a") != first {
		t.Fatal("not stable", first)
	}
	seen := map[string]bool{first: true}
	for _, other := range []string{
		key("q", 0, "volume", "a"), key("p", 1, "volume", "a"), key("p", 0, "volume", "b"),
		key("p", 0, "volumea"), key("p", 0, "volume", "a", ""),
	} {
		if seen[other] {
			t.Fatal("repeated", other)
		}
		seen[other] = true
	}
}
