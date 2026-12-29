GO ?= go
HELM ?= helm
VERSION ?= 0.1.0
CHART := deploy/helm/manageit-kubernetes
RENDER := $(HELM) template manageit $(CHART) --namespace kube-system --set existingSecret=manageit

.PHONY: build test lint manifests images host-test

build:
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "-X main.version=$(VERSION)" -o bin/manageit-cloud-controller-manager ./cmd/manageit-cloud-controller-manager
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "-X github.com/manageit-org/manageit-kubernetes/internal/csi.Version=$(VERSION)" -o bin/manageit-csi ./cmd/manageit-csi

test:
	$(GO) test -race ./...

lint:
	test -z "$$(gofmt -l .)"
	$(GO) vet ./...
	GOOS=linux $(GO) vet ./...

# The plain manifests are rendered from the chart. Edit the chart, not them.
# Helm versions differ in the blank lines they leave, so those go.
manifests:
	$(HELM) lint $(CHART) --set existingSecret=manageit
	$(RENDER) | sed '/^$$/d' > deploy/manifests/manageit.yaml
	$(RENDER) --set snapshots.enabled=true | sed '/^$$/d' > deploy/manifests/manageit-with-snapshots.yaml

# Builds only; OUTPUT=--push publishes to IMAGES. Building both platforms at once
# needs a buildx "docker-container" builder or containerd.
PLATFORMS ?= linux/amd64,linux/arm64
IMAGES ?= manageit-org
OUTPUT ?=
images:
	docker buildx build --platform $(PLATFORMS) --build-arg VERSION=$(VERSION) -f build/Dockerfile.ccm -t $(IMAGES)/manageit-cloud-controller-manager:$(VERSION) $(OUTPUT) .
	docker buildx build --platform $(PLATFORMS) --build-arg VERSION=$(VERSION) -f build/Dockerfile.csi -t $(IMAGES)/manageit-csi:$(VERSION) $(OUTPUT) .

# Formats and mounts loop devices in a throwaway privileged container.
host-test:
	docker build -f build/Dockerfile.csi -t manageit-csi:test .
	GOOS=linux $(GO) test -c -o bin/csi.test ./internal/csi
	docker run --rm --privileged --network none -e MANAGEIT_HOST_TEST=1 -v "$(CURDIR)/bin/csi.test:/csi.test:ro" --entrypoint /csi.test manageit-csi:test -test.run TestHost -test.v
