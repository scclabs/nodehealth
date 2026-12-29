IMG ?= controller:latest
CHART_DIR ?= charts/nodehealth
VERSION ?= $(shell awk '/^appVersion:/ {gsub(/"/,"",$$2); print $$2}' $(CHART_DIR)/Chart.yaml)
CHART_VERSION ?= $(shell awk '/^version:/ {print $$2}' $(CHART_DIR)/Chart.yaml)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
YEAR ?= $(shell date +%Y)
VERSION_PKG := github.com/scclabs/nodehealth/internal/version
LDFLAGS ?= -s -w -X $(VERSION_PKG).Version=$(VERSION) -X $(VERSION_PKG).Commit=$(COMMIT) -X $(VERSION_PKG).BuildDate=$(BUILD_DATE)

ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

CONTAINER_TOOL ?= docker
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

.PHONY: manifests
manifests: controller-gen ## Generate ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd paths="./..." output:crd:artifacts:config=config/crd/bases
	chmod +x hack/sync-helm-crd.sh hack/sync-helm-rbac.sh
	./hack/sync-helm-crd.sh
	./hack/sync-helm-rbac.sh

.PHONY: generate
generate: controller-gen ## Generate DeepCopy implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt",year=$(YEAR) paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: helm-lint
helm-lint: ## Lint and render the Helm chart (default and full-feature configurations).
	helm lint $(CHART_DIR)
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		--set controller.maxSuspectedPercent=0 \
		--set controller.maxSuspectedMin=0 \
		--set controller.eventBridge.enabled=false >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		--set leaderElection=false \
		--set controller.maxUnhealthyPercent=10 \
		--set controller.maxSuspectedPercent=5 \
		--set controller.maxSuspectedMin=1 \
		--set controller.diagnosticCPULimit="" \
		--set controller.diagnosticMemoryLimit="" \
		--set controller.drain.enabled=true \
		--set controller.drain.preDrainGracePeriod="2m" \
		--set controller.remediation.enabled=true \
		--set controller.eventBridge.enabled=true \
		--set controller.eventBridge.allowedControllers="training" \
		--set controller.eventBridge.allowedKinds="TrainTask" \
		--set controller.eventBridge.allowedNamespaces="ml" \
		--set controller.eventBridge.maxAge="15m" \
		--set controller.failover.enabled=true \
		--set controller.failover.standbyTargetPerTopology=2 \
		--set controller.failover.minWorkloadPriority=500 \
		--set controller.failover.webhook.enabled=true \
		--set controller.failover.webhook.certManager.enabled=true \
		--set controller.diagnosticRuntimeClassName=nvidia \
		--set controller.allowedDiagnosticHostPathPrefixes="/mnt/diag-storage" \
		--set controller.diagnosticRunAsNonRoot=true \
		--set controller.diagnosticRunAsUser=1000 \
		--set controller.enableAutoVerify=true \
		--set controller.requireDistinctNamespaces=true \
		--set controller.shardSelector="topology.kubernetes.io/zone=az-a" \
		--set controller.shardID=0 \
		--set controller.shardCount=2 \
		--set controller.webhook.url="https://hooks.example.com/nodehealth" \
		--set controller.webhook.allowProxy=true \
		--set controller.webhook.secretName="webhook-secret" \
		--set controller.webhook.authHeaderSecretName="webhook-auth" \
		--set networkPolicy.enabled=true \
		--set networkPolicy.diagnosticPodIsolation.enabled=true \
		--set podDisruptionBudget.enabled=true \
		--set metrics.tls.secretName="metrics-tls" \
		--set metrics.serviceMonitor.enabled=true \
		--set metrics.prometheusRule.enabled=true \
		--set metrics.grafanaDashboard.enabled=true >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		--set controller.failover.enabled=true \
		--set controller.failover.webhook.enabled=true \
		--set controller.failover.webhook.certManager.enabled=false >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		--set controller.trustedReportSources="nodehealth-l1-condition\,nodehealth-straggler" \
		--set stragglerDetector.enabled=true \
		--set stragglerDetector.prometheusURL="http://vmsingle.mon.svc:8428" \
		--set networkPolicy.enabled=true \
		--set metrics.serviceMonitor.enabled=true \
		--set metrics.prometheusRule.enabled=true >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		--set controller.webhook.urlSecretName="feishu-url-secret" \
		--set controller.webhook.format="feishu" \
		--set controller.webhook.secretName="feishu-sign-secret" \
		--set networkPolicy.enabled=true >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		-f docs/integrations/values-quickstart-dryrun-example.yaml >/dev/null
	helm template nodehealth $(CHART_DIR) --namespace nodehealth-system \
		-f docs/integrations/values-gpu-production-example.yaml >/dev/null

.PHONY: helm-package
helm-package: helm-lint ## Package the nodehealth chart into dist/.
	mkdir -p dist
	helm package $(CHART_DIR) --version $(CHART_VERSION) --app-version $(VERSION) --destination dist

.PHONY: helm-push
helm-push: helm-package ## Push the packaged nodehealth chart to GHCR.
	helm push dist/nodehealth-$(CHART_VERSION).tgz oci://ghcr.io/scclabs/charts

.PHONY: test
test: manifests generate fmt vet ## Run unit tests with race detector.
	go test ./... -race -count=1 -coverprofile cover.out

.PHONY: test-scripts
test-scripts: ## Run offline contract tests for diagnostic image scripts and NPD plugins.
	$(MAKE) -C images/nodehealth-diag test-scripts
	docs/integrations/npd-plugins/test_npd_plugins.sh

.PHONY: test-contract
test-contract: manifests setup-envtest ## Run envtest contract and integration tests against a real apiserver.
	KUBEBUILDER_ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" \
		go test -tags=contract -race ./test/contract/... -count=1 -v

.PHONY: test-e2e
test-e2e: manifests setup-envtest ## Run full-stack automated E2E tests with real compiled binaries and apiserver.
	KUBEBUILDER_ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" \
		go test -tags=e2e -race -timeout=10m ./test/e2e/... -count=1 -v

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter.
	"$(GOLANGCI_LINT)" run

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint configuration.
	"$(GOLANGCI_LINT)" config verify

.PHONY: build
build: manifests generate fmt vet ## Build nodehealth manager binary.
	go build -trimpath -ldflags="$(LDFLAGS)" -o bin/nodehealth ./cmd

.PHONY: build-cli
build-cli: fmt vet ## Build kubectl-nodehealth CLI plugin binary.
	go build -trimpath -ldflags="$(LDFLAGS)" -o bin/kubectl-nodehealth ./cmd/kubectl-nodehealth

.PHONY: build-straggler
build-straggler: fmt vet ## Build nodehealth-straggler detector binary.
	go build -trimpath -ldflags="$(LDFLAGS)" -o bin/nodehealth-straggler ./cmd/nodehealth-straggler

.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) \
		--build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg BUILD_DATE=$(BUILD_DATE) \
		-t ${IMG} .

PLATFORMS ?= linux/arm64,linux/amd64
.PHONY: docker-buildx
docker-buildx: ## Build and push multi-arch docker image for nodehealth.
	- $(CONTAINER_TOOL) buildx create --name nodehealth-builder
	$(CONTAINER_TOOL) buildx use nodehealth-builder
	$(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) \
		$(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) \
		--build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg BUILD_DATE=$(BUILD_DATE) \
		--tag ${IMG} .
	- $(CONTAINER_TOOL) buildx rm nodehealth-builder

LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

CONTROLLER_TOOLS_VERSION ?= v0.22.0
GOLANGCI_LINT_VERSION ?= v2.16.0

ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually" >&2; exit 1; }; \
  printf '%s\n' "$$v")

ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN)
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path >/dev/null

.PHONY: envtest
envtest: $(ENVTEST)
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT)
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@test -f .custom-gcl.yml && { \
		$(GOLANGCI_LINT) custom --destination $(LOCALBIN) --name golangci-lint-custom && \
		mv -f $(LOCALBIN)/golangci-lint-custom $(GOLANGCI_LINT); \
	} || true

define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef
