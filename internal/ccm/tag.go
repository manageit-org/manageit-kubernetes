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

// tag is the ownership mark kept in a load balancer's description, with what
// the API does not otherwise remember.
type tag struct {
	internal bool
	// served is set before the address is first given to the Service. Such a
	// load balancer is never deleted while the Service exists.
	served bool
}

func describe(cluster string, service *v1.Service, t tag) string {
	text := fmt.Sprintf("Kubernetes uid=%s cluster=%s internal=%t served=%t service=%s/%s",
		service.UID, cluster, t.internal, t.served, service.Namespace, service.Name)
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

// readTag returns the mark, if the description still has it.
func readTag(description string) (tag, bool) {
	f := fields(description)
	internal, served := f["internal"], f["served"]
	if (internal != "true" && internal != "false") || (served != "true" && served != "false") {
		return tag{}, false
	}
	return tag{internal: internal == "true", served: served == "true"}, true
}
