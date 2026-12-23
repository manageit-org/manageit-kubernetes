package fakeapi

import "testing"

func TestUnknownFields(t *testing.T) {
	tests := []struct {
		method string
		path   []string
		body   string
		want   string
	}{
		{"POST", []string{"volumes"}, `{"name":"a","size":1}`, ""},
		{"POST", []string{"volumes"}, `{"name":"a","type":"ssd"}`, "type"},
		{"POST", []string{"volumes", "v", "detach"}, ``, ""},
		{"POST", []string{"volumes", "v", "explode"}, ``, "POST volumes/*/explode"},
		{"PATCH", []string{"load-balancers", "l"}, `{"subnet":"s"}`, "subnet"},
		{"POST", []string{"load-balancers"}, `{"listeners":[{"default_pool":{"members":[{"address":"a"}]}}]}`, ""},
		{"POST", []string{"load-balancers"}, `{"listeners":[{"default_pool":{"members":[{"subnet":"s"}]}}]}`, "listeners.*.default_pool.members.*.subnet"},
		{"POST", []string{"load-balancers", "l", "pools", "p", "members"}, `{"subnet":"s","monitor_port":1}`, "monitor_port"},
	}
	for _, tt := range tests {
		if got := unknownField(tt.method, tt.path, []byte(tt.body)); got != tt.want {
			t.Errorf("%s %v %s: got %q, want %q", tt.method, tt.path, tt.body, got, tt.want)
		}
	}
}
