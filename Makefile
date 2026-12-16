BINARY := mongodb-ops-mcp
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
export CGO_ENABLED := 0

.PHONY: help build test race cover vet lint fmt tidy integration lab-up lab-serve lab-test lab-run lab-down lab-status clean

help: ## list the targets
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make \033[36m<target>\033[0m\n"} /^[a-z-]+:.*?##/ {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## build the server binary into bin/
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY) .

test: ## run the unit tests
	go test ./...

race: ## run the unit tests under the race detector
	CGO_ENABLED=1 go test -race ./...

cover: ## run the unit tests with a coverage summary
	go test -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

vet: ## run go vet
	go vet ./...

lint: vet ## run golangci-lint, staticcheck and govulncheck
	golangci-lint run ./...
	staticcheck ./...
	govulncheck ./...

fmt: ## format every Go file
	go fmt ./...

tidy: ## fail on go.mod or go.sum drift
	go mod tidy
	git diff --exit-code -- go.mod go.sum

ifdef TLS
export LAB_TLS := $(TLS)
endif
ifdef MONGO_AUTH
export LAB_MONGO_AUTH := $(MONGO_AUTH)
endif

lab-test: ## run the integration tests against a served lab (V=9.0, optional TLS=1, MONGO_AUTH=scram|x509)
	scripts/lab/lab.sh test $(V)

integration: lab-test ## the same tests, under the name go test gives them

lab-up: ## start and set up the lab for one MongoDB version (V=9.0, optional TLS=1, MONGO_AUTH=scram|x509)
	scripts/lab/lab.sh up $(V)

lab-serve: ## build the server and start it in the lab (V=9.0, optional TLS=1, MONGO_AUTH=scram|x509)
	scripts/lab/lab.sh serve $(V)

lab-run: ## lab-up, lab-serve and the integration tests (V=9.0, optional TLS=1, MONGO_AUTH=scram|x509)
	scripts/lab/lab.sh run $(V)

lab-down: ## remove the lab for one MongoDB version (V=9.0)
	scripts/lab/lab.sh down $(V)

lab-status: ## show the lab containers for one MongoDB version (V=9.0)
	scripts/lab/lab.sh status $(V)

clean: ## remove build output
	rm -rf bin coverage.out
