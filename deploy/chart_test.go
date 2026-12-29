package deploy

import (
	"os/exec"
	"strings"
	"testing"
)

// No registry is chosen yet: installing without one must fail, not pull from a
// name somebody else could take.
func TestImageRepositoriesAreRequired(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	render := func(set string) (string, error) {
		out, err := exec.Command(helm, "template", "x", "helm/manageit-kubernetes", "--set", "existingSecret=s"+set).CombinedOutput()
		return string(out), err
	}
	for _, missing := range []struct{ set, name string }{
		{",images.ccm.repository=", "images.ccm.repository"},
		{",images.csi.repository=", "images.csi.repository"},
	} {
		if out, err := render(missing.set); err == nil || !strings.Contains(out, missing.name) {
			t.Error("rendered without "+missing.name+":", err)
		}
	}
	if out, err := render(""); err != nil {
		t.Fatal(out)
	}
}
