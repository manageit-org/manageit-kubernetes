// Package fakeapi is an in-process stand-in for the ManageIT Cloud API, for
// tests. It copies the behaviour that matters to the callers, including the
// awkward parts: operations that finish some reads later, attaches and detaches
// that fail quietly, and one change at a time on a load balancer.
package fakeapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"time"

	manageit "github.com/manageit-org/manageit-cloud-go"
)

// Project and Token are what the server accepts.
const (
	Project = "01project"
	Token   = "test-token"
)

// Fault makes one request go wrong.
type Fault struct {
	// Match is "METHOD /path-part", such as "POST /volumes".
	Match string
	// Status answers with an error without doing anything.
	Status int
	// Lose does the work and then drops the connection, as a lost answer does.
	Lose bool
	// Forget does the work, and answers it and every repeat of it saying that
	// the outcome is unknown, as after an API process died midway.
	Forget bool
	// Times is how often it applies. Zero means once.
	Times int
}

// Server is the fake API. Lock it to look at or change its state.
type Server struct {
	sync.Mutex
	URL string

	Servers   []manageit.Server
	Volumes   []*manageit.Volume
	Snapshots []*manageit.Snapshot
	Networks  []manageit.Network
	Routers   []manageit.Router
	Flavors   []manageit.LoadBalancerFlavor
	LBs       []*manageit.LoadBalancer

	// Subnets holds the subnet each load balancer was ordered on, and
	// MemberSubnets the one each member added later was given.
	Subnets, MemberSubnets map[string]string

	// FailAttach, FailDetach and FailCreate make the next such operations fail
	// the way the platform does: without an error.
	FailAttach, FailDetach, FailCreate int
	// NoPublicIP makes the next creates of public load balancers fail after
	// the load balancer exists.
	NoPublicIP int
	// SettleAfter is how many reads an operation takes. Default 2.
	SettleAfter int

	// VolumeChanged is called, with the server locked, when an operation on a
	// volume has finished.
	VolumeChanged func(manageit.Volume)

	Faults []*Fault
	// Log holds "METHOD /path" of every request.
	Log []string

	pending map[string]*operation
	keys    map[string]answer
	stale   map[string]bool
	next    int
	http    *httptest.Server
}

type operation struct {
	reads int
	done  func()
}

type answer struct {
	status int
	body   []byte
	print  string
}

// New starts a fake API. Close it when done.
func New() *Server {
	s := &Server{
		SettleAfter: 2, pending: map[string]*operation{}, keys: map[string]answer{}, stale: map[string]bool{},
		Subnets: map[string]string{}, MemberSubnets: map[string]string{},
	}
	s.Flavors = []manageit.LoadBalancerFlavor{
		{ID: 2, Name: "large", HourlyPrice: 20, Active: true},
		{ID: 1, Name: "small", HourlyPrice: 10, Active: true},
		{ID: 3, Name: "old", HourlyPrice: 1},
	}
	s.http = httptest.NewServer(s)
	s.URL = s.http.URL + "/api/v1"
	return s
}

// Close stops the server.
func (s *Server) Close() { s.http.Close() }

func (s *Server) id(prefix string) string {
	s.next++
	return fmt.Sprintf("%s%04d", prefix, s.next)
}

// later runs done after the resource has been read SettleAfter times.
func (s *Server) later(id string, done func()) {
	s.pending[id] = &operation{reads: s.SettleAfter, done: done}
}

func (s *Server) tick() {
	for id, op := range s.pending {
		if op.reads--; op.reads <= 0 {
			delete(s.pending, id)
			op.done()
			if v := s.volume(id); v != nil && s.VolumeChanged != nil {
				s.VolumeChanged(*v)
			}
		}
	}
}

// all makes an empty list encode as a list, as the API does.
func all[T any](items []T) []T { return append([]T{}, items...) }

// Count returns how many requests had the method and a path containing part.
func (s *Server) Count(method, part string) int {
	s.Lock()
	defer s.Unlock()
	n := 0
	for _, line := range s.Log {
		m, path, _ := strings.Cut(line, " ")
		if (method == "" || m == method) && strings.Contains(path, part) {
			n++
		}
	}
	return n
}

// Volume returns a copy of the volume, or nil.
func (s *Server) Volume(id string) *manageit.Volume {
	s.Lock()
	defer s.Unlock()
	if v := s.volume(id); v != nil {
		c := *v
		return &c
	}
	return nil
}

func (s *Server) volume(id string) *manageit.Volume {
	for _, v := range s.Volumes {
		if v.ID == id {
			return v
		}
	}
	return nil
}

func (s *Server) takeFault(r *http.Request) *Fault {
	for _, f := range s.Faults {
		method, part, _ := strings.Cut(f.Match, " ")
		if r.Method == method && strings.HasSuffix(r.URL.Path, part) && f.Times >= 0 {
			if f.Times--; f.Times <= 0 {
				f.Times = -1
			}
			return f
		}
	}
	return nil
}

// ServeHTTP answers one request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.Lock()
	defer s.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/api/v1")
	s.Log = append(s.Log, r.Method+" "+path)
	if r.Header.Get("Authorization") != "Bearer "+Token {
		write(w, http.StatusUnauthorized, message("Unauthenticated."))
		return
	}
	fault := s.takeFault(r)
	if fault != nil && fault.Status != 0 {
		write(w, fault.Status, message("Something went wrong."))
		return
	}
	if r.Method == http.MethodGet {
		s.tick()
	}

	var status int
	var out []byte
	key, print := r.Header.Get("Idempotency-Key"), r.Method+" "+path+" "+string(body)
	if seen, ok := s.keys[key]; key != "" && ok {
		if seen.print != print {
			status, out = http.StatusUnprocessableEntity, message("This Idempotency-Key was already used for a different request.")
		} else {
			status, out = seen.status, seen.body
		}
	} else {
		var value any
		status, value = s.route(r.Method, strings.Split(strings.Trim(path, "/"), "/"), r, body)
		switch v := value.(type) {
		case string:
			out = message(v)
		case nil:
		default:
			var buf bytes.Buffer
			_ = json.NewEncoder(&buf).Encode(map[string]any{"data": v})
			out = buf.Bytes()
		}
		if key != "" && status < 300 {
			s.keys[key] = answer{status, out, print}
		}
	}
	if fault != nil && fault.Forget {
		status, out = http.StatusConflict, []byte(`{"message":"The outcome is unknown.","code":"idempotency_outcome_unknown"}`)
		s.keys[key] = answer{status, out, print}
	}
	if fault != nil && fault.Lose {
		panic(http.ErrAbortHandler)
	}
	write(w, status, out)
}

func write(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func message(text string) []byte {
	b, _ := json.Marshal(map[string]string{"message": text})
	return b
}

func decode[T any](body []byte) T {
	var v T
	_ = json.Unmarshal(body, &v)
	return v
}

const notFound = "The resource was not found."

func (s *Server) route(method string, parts []string, r *http.Request, body []byte) (int, any) {
	if len(parts) == 1 && parts[0] == "load-balancer-flavors" {
		return http.StatusOK, all(s.Flavors)
	}
	if len(parts) < 2 || parts[0] != "projects" || parts[1] != Project {
		return http.StatusNotFound, notFound
	}
	if len(parts) == 2 {
		return http.StatusOK, manageit.Project{ID: Project, Name: "test"}
	}
	rest := parts[3:]
	if method != http.MethodGet && method != http.MethodDelete {
		if unknown := unknownField(method, parts[2:], body); unknown != "" {
			return http.StatusUnprocessableEntity, "The API does not know " + unknown + "."
		}
	}
	switch parts[2] {
	case "servers":
		if len(rest) == 0 {
			return http.StatusOK, all(s.Servers)
		}
		for _, server := range s.Servers {
			if server.ID == rest[0] {
				return http.StatusOK, server
			}
		}
		return http.StatusNotFound, notFound
	case "networks":
		return http.StatusOK, all(s.Networks)
	case "routers":
		return http.StatusOK, all(s.Routers)
	case "volumes":
		return s.volumes(method, rest, body)
	case "snapshots":
		return s.snapshots(method, rest, r, body)
	case "load-balancers":
		return s.loadBalancers(method, rest, body)
	}
	return http.StatusNotFound, notFound
}

func (s *Server) newVolume(name, description, volumeType string, size int) *manageit.Volume {
	id := s.id("vol")
	if volumeType == "" {
		volumeType = "ssd"
	}
	v := &manageit.Volume{
		ID: id, Name: name, Description: description, Size: size, VolumeType: volumeType,
		Status: manageit.VolumeCreating, Serial: fmt.Sprintf("%08d-aaaa-bbbb-c", s.next), CreatedAt: time.Now(),
	}
	s.Volumes = append(s.Volumes, v)
	failed := s.FailCreate > 0
	if failed {
		s.FailCreate--
	}
	s.later(id, func() {
		v.Status = manageit.VolumeAvailable
		if failed {
			v.Status = manageit.VolumeError
		}
	})
	return v
}

func (s *Server) volumes(method string, rest []string, body []byte) (int, any) {
	if len(rest) == 0 {
		if method == http.MethodGet {
			return http.StatusOK, all(s.Volumes)
		}
		req := decode[manageit.VolumeCreateRequest](body)
		return http.StatusCreated, s.newVolume(req.Name, req.Description, req.VolumeType, req.Size)
	}
	v := s.volume(rest[0])
	if v == nil {
		return http.StatusNotFound, notFound
	}
	action := ""
	if len(rest) > 1 {
		action = rest[1]
	}
	switch {
	case method == http.MethodGet:
		return http.StatusOK, v
	case method == http.MethodDelete:
		switch {
		case v.Server != nil:
			return http.StatusConflict, "Detach the volume from its server before deleting it."
		case v.Status == manageit.VolumeInUse:
			return http.StatusUnprocessableEntity, "The cloud platform refused this request."
		case s.snapshotting(v.ID):
			return http.StatusConflict, "A snapshot of this volume is being created."
		}
		s.Volumes = slices.DeleteFunc(s.Volumes, func(o *manageit.Volume) bool { return o == v })
		delete(s.pending, v.ID)
		return http.StatusNoContent, nil
	case action == "attach":
		id := decode[map[string]string](body)["server"]
		i := slices.IndexFunc(s.Servers, func(server manageit.Server) bool { return server.ID == id })
		if i < 0 {
			return http.StatusUnprocessableEntity, "No such server."
		}
		if v.Status != manageit.VolumeAvailable || v.Server != nil {
			return http.StatusConflict, "Only an available volume can be attached."
		}
		v.Server = &manageit.Ref{ID: id, Name: s.Servers[i].Name}
		v.Status = manageit.VolumeAttaching
		failed := s.FailAttach > 0
		if failed {
			s.FailAttach--
		}
		s.later(v.ID, func() {
			v.Status = manageit.VolumeInUse
			if failed {
				v.Status, v.Server = manageit.VolumeAvailable, nil
			}
		})
		return http.StatusOK, v
	case action == "detach":
		if v.Server == nil {
			return http.StatusConflict, "The volume is not attached to a server."
		}
		if v.Status == manageit.VolumeDetaching {
			return http.StatusConflict, "The volume is already being detached."
		}
		was := v.Status
		server := v.Server
		v.Status = manageit.VolumeDetaching
		failed := s.FailDetach > 0 && was == manageit.VolumeInUse
		if failed {
			s.FailDetach--
		}
		s.later(v.ID, func() {
			v.Status, v.Server = manageit.VolumeAvailable, nil
			if failed {
				// The API gives the volume its server back.
				v.Status, v.Server = manageit.VolumeInUse, server
			}
		})
		return http.StatusOK, v
	case action == "extend":
		size := decode[map[string]int](body)["size"]
		was := v.Status
		if (was != manageit.VolumeAvailable && was != manageit.VolumeInUse) || v.Bootable {
			return http.StatusConflict, "The volume cannot be resized in its current state."
		}
		if size <= v.Size {
			return http.StatusUnprocessableEntity, "The size must grow."
		}
		v.Status = manageit.VolumeExtending
		s.later(v.ID, func() { v.Status, v.Size = was, size })
		return http.StatusAccepted, v
	case action == "snapshots":
		req := decode[manageit.SnapshotCreateRequest](body)
		id := s.id("snp")
		snapshot := &manageit.Snapshot{
			ID: id, Name: req.Name, Description: req.Description, Status: manageit.SnapshotCreating,
			Source: manageit.SnapshotSource{Type: "volume", ID: v.ID, Name: v.Name}, Size: v.Size, VolumeType: v.VolumeType, CreatedAt: time.Now(),
		}
		s.Snapshots = append(s.Snapshots, snapshot)
		s.later(id, func() { snapshot.Status = manageit.SnapshotAvailable })
		return http.StatusAccepted, snapshot
	}
	return http.StatusNotFound, notFound
}

func (s *Server) snapshotting(volume string) bool {
	return slices.ContainsFunc(s.Snapshots, func(snapshot *manageit.Snapshot) bool {
		return snapshot.Source.ID == volume && snapshot.Status == manageit.SnapshotCreating
	})
}

func (s *Server) snapshots(method string, rest []string, r *http.Request, body []byte) (int, any) {
	if len(rest) == 0 {
		source := r.URL.Query().Get("volume")
		list := []*manageit.Snapshot{}
		for _, snapshot := range s.Snapshots {
			if source == "" || snapshot.Source.ID == source {
				list = append(list, snapshot)
			}
		}
		return http.StatusOK, list
	}
	i := slices.IndexFunc(s.Snapshots, func(o *manageit.Snapshot) bool { return o.ID == rest[0] })
	if i < 0 {
		return http.StatusNotFound, notFound
	}
	snapshot := s.Snapshots[i]
	switch {
	case method == http.MethodGet:
		return http.StatusOK, snapshot
	case method == http.MethodDelete:
		if snapshot.Status == manageit.SnapshotCreating {
			return http.StatusConflict, "The snapshot is still being created."
		}
		s.Snapshots = slices.Delete(s.Snapshots, i, i+1)
		return http.StatusNoContent, nil
	case len(rest) > 1 && rest[1] == "volumes":
		req := decode[manageit.VolumeFromSnapshotRequest](body)
		return http.StatusCreated, s.newVolume(req.Name, req.Description, req.VolumeType, max(req.Size, snapshot.Size))
	}
	return http.StatusNotFound, notFound
}
