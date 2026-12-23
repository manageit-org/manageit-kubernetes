package fakeapi

import (
	"encoding/json"
	"slices"
	"strings"
)

// accepted lists the body fields of every write, from the API's own request
// validation and not from the client's types, so that a field the API does not
// know fails here. "*" stands for an ID in a route and for an element of a list.
var accepted = map[string][]string{
	"POST volumes":             {"name", "size", "description", "volume_type"},
	"POST volumes/*/attach":    {"server"},
	"POST volumes/*/detach":    {},
	"POST volumes/*/extend":    {"size"},
	"POST volumes/*/snapshots": {"name", "description"},
	"POST snapshots/*/volumes": {"name", "size", "description", "volume_type"},

	"POST load-balancers": append([]string{
		"name", "description", "subnet", "vip_address", "admin_state_up", "flavor", "cycle", "ipv4", "networks.*",
	}, nested("listeners.*.", append([]string{
		"name", "protocol", "protocol_port", "connection_limit", "admin_state_up",
	}, nested("default_pool.", append(append([]string{"name", "protocol", "lb_algorithm", "admin_state_up"},
		nested("members.*.", []string{"name", "address", "protocol_port", "weight", "backup"})...),
		nested("healthmonitor.", monitorFields)...))...))...),
	"PATCH load-balancers/*":                       {"name", "description", "admin_state_up"},
	"POST load-balancers/*/listeners":              {"name", "description", "protocol", "protocol_port", "connection_limit", "default_pool", "admin_state_up"},
	"POST load-balancers/*/pools":                  {"name", "description", "protocol", "lb_algorithm", "admin_state_up"},
	"PATCH load-balancers/*/pools/*":               {"name", "description", "lb_algorithm", "admin_state_up"},
	"POST load-balancers/*/pools/*/members":        {"name", "address", "protocol_port", "weight", "subnet", "backup", "admin_state_up"},
	"POST load-balancers/*/pools/*/health-monitor": monitorFields,
}

var monitorFields = []string{
	"name", "type", "delay", "timeout", "max_retries", "max_retries_down", "http_method", "url_path", "expected_codes", "admin_state_up",
}

func nested(prefix string, fields []string) []string {
	out := make([]string, len(fields))
	for i, f := range fields {
		out[i] = prefix + f
	}
	return out
}

// unknownField returns what in a write the API would not know: the route itself
// or a field of its body. rest is the path below the project.
func unknownField(method string, rest []string, body []byte) string {
	route := slices.Clone(rest)
	for i := 1; i < len(route); i += 2 {
		route[i] = "*"
	}
	name := method + " " + strings.Join(route, "/")
	fields, ok := accepted[name]
	if !ok {
		return name
	}
	if len(body) == 0 {
		return ""
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		return "a body that is not JSON"
	}
	return walk("", value, fields)
}

func walk(path string, value any, fields []string) string {
	switch v := value.(type) {
	case map[string]any:
		for key, child := range v {
			at := strings.TrimPrefix(path+"."+key, ".")
			if !slices.ContainsFunc(fields, func(f string) bool { return f == at || strings.HasPrefix(f, at+".") }) {
				return at
			}
			if unknown := walk(at, child, fields); unknown != "" {
				return unknown
			}
		}
	case []any:
		for _, child := range v {
			if unknown := walk(path+".*", child, fields); unknown != "" {
				return unknown
			}
		}
	}
	return ""
}
