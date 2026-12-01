.DEFAULT_GOAL := help

## Shell config
SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c

## Tools
GO ?= go
KUBECTL ?= $(GO) tool k8s.io/kubernetes/cmd/kubectl
KIND ?= $(GO) tool sigs.k8s.io/kind
GOLANGCI_LINT ?= $(GO) tool github.com/golangci/golangci-lint/v2/cmd/golangci-lint
KO ?= $(GO) tool github.com/google/ko
CONTROLLER_GEN ?= $(GO) tool sigs.k8s.io/controller-tools/cmd/controller-gen
CLIENT_GEN ?= $(GO) tool k8s.io/code-generator/cmd/client-gen
LISTER_GEN ?= $(GO) tool k8s.io/code-generator/cmd/lister-gen
INFORMER_GEN ?= $(GO) tool k8s.io/code-generator/cmd/informer-gen
HELM ?= $(GO) tool helm.sh/helm/v4/cmd/helm
KUBECONFORM ?= $(GO) tool github.com/yannh/kubeconform/cmd/kubeconform
# Pinned via go run because kube-linter v0.8.3 imports autoscaling/v2beta1, removed in k8s.io/api v0.37.
KUBE_LINTER ?= $(GO) run golang.stackrox.io/kube-linter/cmd/kube-linter@v0.8.3
SETUP_ENVTEST ?= $(GO) tool sigs.k8s.io/controller-runtime/tools/setup-envtest

MODULE := $(shell $(GO) list -m)
BUILD_TAGS := unit,envtest,e2e,perf

K8S_VERSION := $(shell $(GO) list -m -f '{{ .Version }}' k8s.io/api)
ENVTEST_K8S_VERSION := $(shell echo $(K8S_VERSION) | sed -E 's/v0\.([0-9]+)\.[0-9]+/1.\1.x/')

# KIND
KIND_CLUSTER_NAME ?= kind-scheduler-test
KIND_CONTEXT := kind-$(KIND_CLUSTER_NAME)
KIND_NAMESPACE ?= qsched
KIND_KUBECTL := $(KUBECTL) --context "$(KIND_CONTEXT)"
KIND_HELM := $(HELM) --kube-context "$(KIND_CONTEXT)"

CMD := $(CURDIR)/cmd/scheduler

## Location for build artifacts
BUILD_DIR := $(CURDIR)/build
GEN_STAMP := $(BUILD_DIR)/.generated
API_SRCS := $(shell find apis -name '*.go' ! -name 'zz_generated.*')

# Binary
LOCALBIN_DIR := $(CURDIR)/bin

# Image
IMG_DIR := $(BUILD_DIR)/image
IMG_TAR_FILE := $(IMG_DIR)/scheduler.tar

# Helm
CHART_DIR := $(CURDIR)/charts/qsched
HELM_BUILD_DIR := $(BUILD_DIR)/helm
HELM_RENDERED_FILE := $(HELM_BUILD_DIR)/rendered.yaml

$(BUILD_DIR):
	mkdir -p "$(BUILD_DIR)"

$(LOCALBIN_DIR):
	mkdir -p "$(LOCALBIN_DIR)"

$(IMG_DIR):
	mkdir -p "$(IMG_DIR)"

$(HELM_BUILD_DIR):
	mkdir -p "$(HELM_BUILD_DIR)"

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

.PHONY: clean
clean: ## Clean up files.
	find . -name .DS_Store -type f -delete
	-chmod -R +w $(BUILD_DIR) $(LOCALBIN_DIR) 2>/dev/null || true
	rm -rf $(BUILD_DIR) $(LOCALBIN_DIR)

##@ Development

$(GEN_STAMP): $(API_SRCS) | $(BUILD_DIR)
	@$(MAKE) generate
	@touch $(GEN_STAMP)

.PHONY: generate
generate: generate-code generate-manifests | $(BUILD_DIR) ## Generate files.
	@touch $(GEN_STAMP)

.PHONY: generate-manifests
generate-manifests: ## Generate Kubernetes manifests.
	$(CONTROLLER_GEN) paths=./apis/... crd:crdVersions=v1 output:crd:artifacts:config=$(CHART_DIR)/templates

.PHONY: generate-code
generate-code: controller-gen-objects generate-k8s-clients ## Generate code.

.PHONY: controller-gen-objects
controller-gen-objects:
	$(CONTROLLER_GEN) object paths=./apis/...

.PHONY: generate-k8s-clients
generate-k8s-clients: k8s-client-gen k8s-lister-gen k8s-informer-gen

.PHONY: k8s-client-gen
k8s-client-gen: controller-gen-objects
	$(CLIENT_GEN) \
		--clientset-name "scheduling" \
		--input-base $(MODULE)/apis \
		--input scheduling/v1 \
		--output-dir ./client/clientset \
		--output-pkg $(MODULE)/client/clientset

.PHONY: k8s-lister-gen
k8s-lister-gen: controller-gen-objects
	$(LISTER_GEN) \
		--output-dir ./client/listers \
		--output-pkg $(MODULE)/client/listers \
		./apis/scheduling/v1

.PHONY: k8s-informer-gen
k8s-informer-gen: controller-gen-objects k8s-client-gen k8s-lister-gen
	$(INFORMER_GEN) \
		--versioned-clientset-package $(MODULE)/client/clientset/scheduling \
		--listers-package $(MODULE)/client/listers \
		--output-dir ./client/informers \
		--output-pkg $(MODULE)/client/informers \
		./apis/scheduling/v1

.PHONY: check
check: $(GEN_STAMP) go-tidy-check go-fix-check lint helm-lint test test-envtest test-e2e ## Run all automated checks.

.PHONY: fix
fix: $(GEN_STAMP) go-tidy go-fix lint-fix ## Run all automated fixes.

.PHONY: go-tidy
go-tidy: $(GEN_STAMP) ## Tidy go.mod and go.sum.
	$(GO) mod tidy

.PHONY: go-tidy-check
go-tidy-check: $(GEN_STAMP) ## Check if go.mod and go.sum are tidy.
	$(GO) mod tidy --diff

.PHONY: go-fix
go-fix: $(GEN_STAMP) ## Run go fix.
	$(GO) fix -tags=$(BUILD_TAGS) ./...

.PHONY: go-fix-check
go-fix-check: $(GEN_STAMP) ## Check if go fix has any pending changes.
	$(GO) fix -tags=$(BUILD_TAGS) -diff ./...

.PHONY: go-mod-download
go-mod-download: ## Download dependencies from go.mod and go.sum.
	$(GO) mod download

.PHONY: install-deps
install-deps: go-mod-download ## Install dependencies.

.PHONY: lint
lint: $(GEN_STAMP) ## Run linters.
	$(GOLANGCI_LINT) run ./...

.PHONY: lint-fix
lint-fix: $(GEN_STAMP) ## Run linters and perform fixes.
	$(GOLANGCI_LINT) run --fix ./...

.PHONY: helm-render
helm-render: $(GEN_STAMP) | $(HELM_BUILD_DIR) ## Render the Helm chart manifests.
	$(HELM) template qsched $(CHART_DIR) \
		--namespace qsched \
		> $(HELM_RENDERED_FILE)

.PHONY: helm-kubeconform
helm-kubeconform: helm-render ## Validate rendered Helm chart with kubeconform.
	$(KUBECONFORM) -strict -summary -skip CustomResourceDefinition $(HELM_RENDERED_FILE)

.PHONY: helm-kube-linter
helm-kube-linter: helm-render ## Lint rendered Helm chart with kube-linter.
	$(KUBE_LINTER) lint $(HELM_RENDERED_FILE)

.PHONY: helm-lint
helm-lint: helm-kubeconform helm-kube-linter ## Run Helm chart linting (helm lint, kubeconform, kube-linter).
	$(HELM) lint $(CHART_DIR)

.PHONY: test
test: TESTFLAGS := -v -race
test: TESTTARGET := ./...
test: $(GEN_STAMP) ## Run unit tests.
	$(GO) test -tags=unit $(TESTFLAGS) $(TESTTARGET)

.PHONY: test-envtest
test-envtest: TESTFLAGS := -v -race
test-envtest: TESTTARGET := ./...
test-envtest: $(GEN_STAMP) | $(LOCALBIN_DIR) ## Run envtest tests.
	KUBEBUILDER_ASSETS="$(shell $(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN_DIR) -p path)" \
	$(GO) test -tags=envtest $(TESTFLAGS) $(TESTTARGET)

.PHONY: test-e2e
test-e2e: TESTFLAGS := -v -race -parallel 2
test-e2e: TESTTARGET := ./test/e2e/...
test-e2e: $(GEN_STAMP) ## Run e2e tests.
	$(GO) test -tags=e2e $(TESTFLAGS) $(TESTTARGET)

.PHONY: test-all
test-all: test test-envtest test-e2e ## Run unit, envtest, and e2e tests.

.PHONY: bench
bench: BENCHFLAGS := -bench=. -benchmem
bench: $(GEN_STAMP) ## Run unit micro-benchmarks.
	$(GO) test -tags=unit -run='^$$' $(BENCHFLAGS) ./...

.PHONY: bench-e2e
bench-e2e: BENCHFLAGS := -bench=. -benchmem
bench-e2e: $(GEN_STAMP) | $(LOCALBIN_DIR) ## Run scheduler performance benchmarks (envtest).
	KUBEBUILDER_ASSETS="$(shell $(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN_DIR) -p path)" \
	$(GO) test -tags=perf -run='^$$' $(BENCHFLAGS) ./test/perf/...

##@ Build

.PHONY: build
build: $(GEN_STAMP) | $(LOCALBIN_DIR) ## Build manager binary.
	$(GO) build -o $(LOCALBIN_DIR)/scheduler $(CMD)

.PHONY: run
run: $(GEN_STAMP) ## Run the scheduler.
	$(GO) run $(CMD)

.PHONY: image
image: PUSH := false
image: $(GEN_STAMP) | $(IMG_DIR) ## Build an image and optionally push it.
	KO_DOCKER_REPO=qsched \
		$(KO) build \
			--push=$(PUSH) \
			--platform=linux/$(shell $(GO) env GOARCH) \
			--tarball=$(IMG_TAR_FILE) \
			--bare \
			--tags=development \
			$(CMD)

##@ KIND

.PHONY: kind-down
kind-down: ## Delete the KIND testing cluster.
	$(KIND) delete cluster --name "$(KIND_CLUSTER_NAME)"

.PHONY: kind-up
kind-up: ## Ensure the KIND testing cluster exists (no-op if already running).
	@if $(KIND) get clusters 2>/dev/null | grep -qx "$(KIND_CLUSTER_NAME)"; then \
		echo "KIND cluster '$(KIND_CLUSTER_NAME)' already exists"; \
	else \
		$(KIND) create cluster --name "$(KIND_CLUSTER_NAME)"; \
	fi

.PHONY: kind-create
kind-create: kind-down ## Recreate the KIND testing cluster from scratch.
	$(KIND) create cluster --name "$(KIND_CLUSTER_NAME)"

.PHONY: kind-deploy
kind-deploy: $(GEN_STAMP) image kind-up ## Build, load, and deploy qsched + base manifests into KIND.
	$(KIND) load image-archive $(IMG_TAR_FILE) --name "$(KIND_CLUSTER_NAME)"
	$(KIND_HELM) upgrade --install qsched $(CHART_DIR) \
		--values test/kind/values.yaml \
		--namespace $(KIND_NAMESPACE) \
		--create-namespace \
		--wait \
		--timeout 2m
	$(KIND_KUBECTL) -n $(KIND_NAMESPACE) rollout restart deployment/qsched-scheduler
	$(KIND_KUBECTL) -n $(KIND_NAMESPACE) rollout status deployment/qsched-scheduler --timeout=2m
	$(KIND_KUBECTL) wait --for=condition=Established --timeout=60s crd/queues.scheduling.qsched.io
	$(KIND_KUBECTL) apply -f test/kind/base

.PHONY: kind-status
kind-status: ## Show scheduler pods, queues, and workload pods in KIND.
	@echo "=== Scheduler ($(KIND_NAMESPACE)) ==="
	@$(KIND_KUBECTL) -n $(KIND_NAMESPACE) get pods -o wide
	@echo ""
	@echo "=== Queues ==="
	@$(KIND_KUBECTL) get queues -o wide
	@echo ""
	@echo "=== Default Namespace Pods ==="
	@$(KIND_KUBECTL) -n default get pods -o wide

.PHONY: kind-logs
kind-logs: ## Stream qsched scheduler logs from KIND.
	$(KIND_KUBECTL) -n $(KIND_NAMESPACE) logs -f deployment/qsched-scheduler

.PHONY: kind-clean
kind-clean: ## Delete sample pods and ephemeral queues in KIND.
	-$(KIND_KUBECTL) -n default delete pod -l scheduling.qsched.io/queue --ignore-not-found --wait=true
	-$(KIND_KUBECTL) delete queue ephemeral-team --ignore-not-found
