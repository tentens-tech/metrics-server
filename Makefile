BINARY ?= metrics-server
IMAGE  ?= ghcr.io/tentens-tech/metrics-server
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# Set with -ldflags -X; sent in the User-Agent of remote write pushes
VERSION_VAR := github.com/tentens-tech/metrics-server/pkg/pusher.Version

.DEFAULT_GOAL := help
.PHONY: help build test fuzz lint vuln docker-build e2e clean

help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

build: ## Build the binary
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X $(VERSION_VAR)=$(VERSION)" -o $(BINARY) .

test: ## Run unit tests with the race detector, writes coverage.out
	go test -race -coverprofile=coverage.out -covermode=atomic ./...
	go tool cover -func=coverage.out | tail -1

FUZZTIME ?= 30s

fuzz: ## Run every fuzz test for FUZZTIME (default 30s) each
	go test -run '^$$' -fuzz '^FuzzJsonExtractor$$' -fuzztime $(FUZZTIME) ./pkg/processor
	go test -run '^$$' -fuzz '^FuzzProcessEvent$$' -fuzztime $(FUZZTIME) ./pkg/processor
	go test -run '^$$' -fuzz '^FuzzParseExtraLabels$$' -fuzztime $(FUZZTIME) ./pkg/processor
	go test -run '^$$' -fuzz '^FuzzEncodeRemoteWrite$$' -fuzztime $(FUZZTIME) ./pkg/pusher

lint: ## Run golangci-lint
	golangci-lint run ./...

vuln: ## Check dependencies and stdlib for known vulnerabilities
	go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...

docker-build: ## Build the docker image, e.g. make docker-build IMAGE=metrics-server
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE):$(VERSION) -f deployment/docker/Dockerfile .

e2e: ## Run the docker end-to-end tests, e.g. make e2e SUITES="pull push"
	test/e2e/run.sh $(SUITES)

clean: ## Remove build outputs and e2e logs
	rm -f $(BINARY) coverage.out
	rm -rf test/e2e/.logs
