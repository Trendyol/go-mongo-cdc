LOCALBIN ?= $(shell pwd)/bin
GOLANGCI_LINT_VERSION ?= v2.16.0
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
GO_MOD_TOOLCHAIN ?= go$(shell awk '/^go /{print $$2; exit}' go.mod)

MONGO_VERSION ?= 8.0
MONGO_PORT ?= 27017
MONGO_CONTAINER ?= go-mongo-cdc-test

KIND ?= kind
KIND_CLUSTER ?= go-mongo-cdc-e2e
K8S_CDC_IMAGE ?= go-mongo-cdc-k8s-e2e:local

.PHONY: all fmt vet lint lint-changed test bench coverage start-mongo stop-mongo test-integration test-k8s-e2e tidy clean golangci-lint

all: fmt vet lint test

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

golangci-lint: $(GOLANGCI_LINT)

$(GOLANGCI_LINT): $(LOCALBIN)
	@test -s $(GOLANGCI_LINT) || { \
		echo "Installing golangci-lint $(GOLANGCI_LINT_VERSION) with $(GO_MOD_TOOLCHAIN)..."; \
		GOBIN=$(LOCALBIN) GOTOOLCHAIN=$(GO_MOD_TOOLCHAIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) && \
		mv $(LOCALBIN)/golangci-lint $(GOLANGCI_LINT); \
	}

fmt: golangci-lint
	$(GOLANGCI_LINT) fmt --config=.golangci.yml
	cd example/grafana && $(GOLANGCI_LINT) fmt --config=../../.golangci.yml
	cd test/k8s && $(GOLANGCI_LINT) fmt --config=../../.golangci.yml

vet:
	go vet ./...
	cd example/grafana && go vet ./...
	cd test/k8s && go vet ./... && go vet -tags=k8s_e2e ./...

lint: golangci-lint
	$(GOLANGCI_LINT) run --config=.golangci.yml --timeout=5m ./...
	$(GOLANGCI_LINT) run --config=.golangci.yml --build-tags=integration --timeout=5m .
	cd example/grafana && $(GOLANGCI_LINT) run --config=../../.golangci.yml --timeout=5m ./...
	cd test/k8s && $(GOLANGCI_LINT) run --config=../../.golangci.yml --build-tags=k8s_e2e --timeout=5m ./...

lint-changed: golangci-lint
	$(GOLANGCI_LINT) run --config=.golangci.yml --new-from-rev=HEAD --timeout=5m ./...
	$(GOLANGCI_LINT) run --config=.golangci.yml --build-tags=integration --new-from-rev=HEAD --timeout=5m .
	cd example/grafana && $(GOLANGCI_LINT) run --config=../../.golangci.yml --new-from-rev=HEAD --timeout=5m ./...
	cd test/k8s && $(GOLANGCI_LINT) run --config=../../.golangci.yml --build-tags=k8s_e2e --new-from-rev=HEAD --timeout=5m ./...

test:
	go test -race -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./stream

coverage:
	go test -race -coverprofile=coverage.out -covermode=atomic ./...
	go tool cover -func=coverage.out

start-mongo:
	MONGO_VERSION=$(MONGO_VERSION) MONGO_PORT=$(MONGO_PORT) MONGO_CONTAINER=$(MONGO_CONTAINER) ./scripts/start_mongo.sh

stop-mongo:
	MONGO_CONTAINER=$(MONGO_CONTAINER) ./scripts/stop_mongo.sh

test-integration:
	@cleanup() { MONGO_CONTAINER=$(MONGO_CONTAINER) ./scripts/stop_mongo.sh; }; \
	trap cleanup EXIT; \
	trap 'cleanup; exit 130' INT; \
	trap 'cleanup; exit 143' TERM; \
	MONGO_VERSION=$(MONGO_VERSION) MONGO_PORT=$(MONGO_PORT) MONGO_CONTAINER=$(MONGO_CONTAINER) ./scripts/start_mongo.sh && \
	MONGO_URI="mongodb://localhost:$(MONGO_PORT)/?replicaSet=rs0" go test -v -race -tags=integration -count=1 -run TestIntegration .

test-k8s-e2e:
	@docker build --provenance=false --sbom=false -f test/k8s/Dockerfile -t "$(K8S_CDC_IMAGE)" . && \
	kubeconfig="$$(mktemp)" && \
	cleanup() { $(KIND) delete cluster --name "$(KIND_CLUSTER)" >/dev/null 2>&1 || true; rm -f "$$kubeconfig"; }; \
	trap cleanup EXIT; \
	trap 'cleanup; exit 130' INT; \
	trap 'cleanup; exit 143' TERM; \
	$(KIND) delete cluster --name "$(KIND_CLUSTER)" >/dev/null 2>&1 || true; \
	$(KIND) create cluster --name "$(KIND_CLUSTER)" --kubeconfig "$$kubeconfig" --wait 120s && \
	$(KIND) load docker-image "$(K8S_CDC_IMAGE)" --name "$(KIND_CLUSTER)" && \
	docker exec "$(KIND_CLUSTER)-control-plane" crictl pull "docker.io/library/mongo:$(MONGO_VERSION)" && \
	cd test/k8s && KUBECONFIG="$$kubeconfig" K8S_REQUIRE_CLUSTER=true MONGO_VERSION="$(MONGO_VERSION)" K8S_CDC_IMAGE="$(K8S_CDC_IMAGE)" \
		go test -v -race -tags=k8s_e2e -count=1 -timeout=15m -run TestK8sE2E .

tidy:
	go mod tidy
	cd example/grafana && go mod tidy
	cd test/k8s && go mod tidy

clean:
	rm -rf $(LOCALBIN) coverage.out coverage.txt coverage.html
