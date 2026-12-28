.DEFAULT_GOAL := help

BINARY   := orc-tools
CMD_PKG  := ./tools/orc-tools
BIN_DIR  := bin
DIST_DIR := dist
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)
TARGETS  := darwin/arm64 linux/amd64 linux/arm64 windows/amd64

.PHONY: help build install build-all test vet fmt clean

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

build: ## Build orc-tools for the current platform
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD_PKG)

install: ## Install orc-tools into GOPATH/bin
	CGO_ENABLED=0 go install -trimpath -ldflags "$(LDFLAGS)" $(CMD_PKG)

build-all: ## Cross-compile release archives for all supported platforms into dist/
	@rm -rf $(DIST_DIR) && mkdir -p $(DIST_DIR)
	@for target in $(TARGETS); do \
		os=$${target%/*}; \
		arch=$${target#*/}; \
		stage="$(DIST_DIR)/$(BINARY)_$(VERSION)_$${os}_$${arch}"; \
		mkdir -p "$$stage"; \
		bin="$(BINARY)"; \
		if [ "$$os" = "windows" ]; then bin="$(BINARY).exe"; fi; \
		echo "Building $$bin for $$os/$$arch..."; \
		CGO_ENABLED=0 GOOS="$$os" GOARCH="$$arch" go build -trimpath -ldflags "$(LDFLAGS)" -o "$$stage/$$bin" $(CMD_PKG) || exit 1; \
		cp LICENSE README.md "$$stage/"; \
		if [ "$$os" = "windows" ]; then \
			(cd $(DIST_DIR) && zip -rq "$(BINARY)_$(VERSION)_$${os}_$${arch}.zip" "$(BINARY)_$(VERSION)_$${os}_$${arch}") || exit 1; \
		else \
			tar -C $(DIST_DIR) -czf "$(DIST_DIR)/$(BINARY)_$(VERSION)_$${os}_$${arch}.tar.gz" "$(BINARY)_$(VERSION)_$${os}_$${arch}" || exit 1; \
		fi; \
		rm -rf "$$stage"; \
	done
	@if command -v sha256sum >/dev/null 2>&1; then \
		(cd $(DIST_DIR) && sha256sum $(BINARY)_* > checksums.txt); \
	else \
		(cd $(DIST_DIR) && shasum -a 256 $(BINARY)_* > checksums.txt); \
	fi
	@ls -lh $(DIST_DIR)

test: ## Run all unit tests with race detector
	go test -race ./...

vet: ## Run go vet
	go vet ./...

fmt: ## Format Go source files (excluding proto/)
	gofmt -w $$(find . -name '*.go' -not -path './proto/*')

clean: ## Remove build and dist artifacts
	rm -rf $(BIN_DIR) $(DIST_DIR)
