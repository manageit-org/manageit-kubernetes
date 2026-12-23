// Package deploy holds the checks of the rendered manifests.
package deploy

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/serializer"
	yamlreader "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
)

// Every object must decode into its type, with no unknown or repeated field.
func TestManifests(t *testing.T) {
	decoder := serializer.NewCodecFactory(scheme.Scheme, serializer.EnableStrict).UniversalDeserializer()
	for _, path := range []string{"manifests/manageit.yaml", "manifests/manageit-with-snapshots.yaml", "manifests/secret.example.yaml"} {
		t.Run(path, func(t *testing.T) {
			content, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			documents := yamlreader.NewYAMLReader(bufio.NewReader(bytes.NewReader(content)))
			var kinds []string
			for {
				document, err := documents.Read()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(document), "apiVersion: snapshot.storage.k8s.io/") {
					continue
				}
				if !strings.Contains(string(document), "kind:") {
					continue
				}
				_, kind, err := decoder.Decode(document, nil, nil)
				if err != nil {
					t.Fatalf("%v:\n%s", err, document)
				}
				kinds = append(kinds, kind.Kind)
			}
			if len(kinds) == 0 {
				t.Fatal("no objects")
			}
			if !strings.Contains(path, "secret") && slices.Contains(kinds, "Secret") {
				t.Fatal("the manifests must not carry a Secret")
			}
		})
	}
}
