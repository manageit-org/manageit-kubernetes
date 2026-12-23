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
		{",images.csi.repository=r/csi", "images.ccm.repository"},
		{",images.ccm.repository=r/ccm", "images.csi.repository"},
	} {
		if out, err := render(missing.set); err == nil || !strings.Contains(out, missing.name) {
			t.Error("rendered without "+missing.name+":", err)
		}
	}
	if out, err := render(",images.ccm.repository=r/ccm,images.csi.repository=r/csi"); err != nil {
		t.Fatal(out)
	}
}
