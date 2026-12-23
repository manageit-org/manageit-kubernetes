package ccm

import (
	"fmt"
	"strings"

	v1 "k8s.io/api/core/v1"
)

// Name is the name of the load balancer of a Service. It holds the Service's
// UID, so it is unique and only this controller would use it.
func Name(cluster string, service *v1.Service) string {
	name := "k8s-" + cluster + "-" + string(service.UID)
	if len(name) > 200 {
		name = name[len(name)-200:]
	}
	return name
}

// tag is the ownership mark kept in a load balancer's description, with the
// choices that cannot be read back from the API.
type tag struct {
	internal bool
	// subnet is the VIP's subnet, empty for the shared network.
	subnet string
}

func describe(cluster string, service *v1.Service, t tag) string {
	subnet := t.subnet
	if subnet == "" {
		subnet = "-"
	}
	text := fmt.Sprintf("Kubernetes uid=%s cluster=%s internal=%t subnet=%s service=%s/%s",
		service.UID, cluster, t.internal, subnet, service.Namespace, service.Name)
	if len(text) > 500 {
		text = text[:500]
	}
	return text
}

func fields(description string) map[string]string {
	found := map[string]string{}
	for _, field := range strings.Fields(description) {
		if key, value, ok := strings.Cut(field, "="); ok {
			found[key] = value
		}
	}
	return found
}

func tagged(description, cluster string, service *v1.Service) bool {
	f := fields(description)
	return f["uid"] == string(service.UID) && f["cluster"] == cluster
}

// readTag returns the recorded choices, if the description still has them.
func readTag(description string) (tag, bool) {
	f := fields(description)
	internal, subnet := f["internal"], f["subnet"]
	if (internal != "true" && internal != "false") || subnet == "" {
		return tag{}, false
	}
	if subnet == "-" {
		subnet = ""
	}
	return tag{internal: internal == "true", subnet: subnet}, true
}
