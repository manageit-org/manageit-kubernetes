GO ?= go
HELM ?= helm
VERSION ?= 0.1.0
CHART := deploy/helm/manageit-kubernetes
CLIENT ?= ../manageit-cloud-go
# The plain manifests name no registry: whoever applies them puts theirs.
RENDER := $(HELM) template manageit $(CHART) --namespace kube-system --set existingSecret=manageit \
	--set images.ccm.repository=REGISTRY/manageit-cloud-controller-manager --set images.csi.repository=REGISTRY/manageit-csi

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
manifests:
	$(HELM) lint $(CHART) --set existingSecret=manageit --set images.ccm.repository=r --set images.csi.repository=r
	$(RENDER) > deploy/manifests/manageit.yaml
	$(RENDER) --set snapshots.enabled=true > deploy/manifests/manageit-with-snapshots.yaml

# Builds only; add --push and registry tags yourself to publish. Building both
# platforms at once needs a buildx "docker-container" builder or containerd.
PLATFORMS ?= linux/amd64,linux/arm64
images:
	docker buildx build --platform $(PLATFORMS) --build-context cloudgo=$(CLIENT) --build-arg VERSION=$(VERSION) -f build/Dockerfile.ccm -t manageit-cloud-controller-manager:$(VERSION) .
	docker buildx build --platform $(PLATFORMS) --build-context cloudgo=$(CLIENT) --build-arg VERSION=$(VERSION) -f build/Dockerfile.csi -t manageit-csi:$(VERSION) .

# Formats and mounts loop devices in a throwaway privileged container.
host-test:
	docker build --build-context cloudgo=$(CLIENT) -f build/Dockerfile.csi -t manageit-csi:test .
	GOOS=linux $(GO) test -c -o bin/csi.test ./internal/csi
	docker run --rm --privileged --network none -e MANAGEIT_HOST_TEST=1 -v "$(CURDIR)/bin/csi.test:/csi.test:ro" --entrypoint /csi.test manageit-csi:test -test.run TestHost -test.v
