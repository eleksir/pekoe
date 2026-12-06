# Pekoe Makefile
# Supports: Linux, Windows, FreeBSD, macOS (GNU Make)

BINARY_NAME := pekoe
GO := go

PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 freebsd/amd64

# Version info
# - If git tag exists: version is tag (strip leading "v" if present)
# - If no tag: version is "0.0" + git hash (e.g., 0.0-abcde)
# - If no git repo: version is "unknown"
# Can be overridden via command line: make build VERSION=1.2.3

# Check whether we are inside a git work tree (a linked worktree has a .git
# file, not a directory, so ask git rather than testing for .git).
GIT_EXISTS := $(shell git rev-parse --is-inside-work-tree 2>/dev/null)

ifeq ($(GIT_EXISTS),true)
    # Git repo exists
    GIT_DESCRIBE := $(shell git describe --tags --abbrev=0 2>/dev/null)
    
    ifdef VERSION
        # Manual VERSION override takes priority
        _VERSION := $(VERSION)
    else ifneq ($(GIT_DESCRIBE),)
        # Has tag - use it (strip leading v if present)
        _VERSION := $(shell echo "$(GIT_DESCRIBE)" | sed 's/^v//')
    else
        # No tag - use 0.0 + git hash
        GIT_HASH := $(shell git rev-parse --short=5 HEAD 2>/dev/null)
        _VERSION := 0.0-$(GIT_HASH)
    endif

    # Build-time git identity for INFO redis_git_sha1 / redis_git_dirty:
    # 8 hex digits like Redis' `git show-ref --head --hash=8`, and a 0/1 dirty
    # flag (`server.c:6426-6427` renders >0 as 1).
    GIT_SHA1 := $(shell git rev-parse --short=8 HEAD 2>/dev/null || echo 00000000)
    GIT_DIRTY := $(shell git diff --quiet 2>/dev/null && echo 0 || echo 1)
else
    # No git repo - use the no-git shape
    _VERSION := unknown
    GIT_SHA1 := 00000000
    GIT_DIRTY := 0
endif

VERSION_STRING := $(_VERSION)

# Build flags
LDFLAGS := -s -w -X main.version=$(VERSION_STRING) -X github.com/eleksir/pekoe/internal/server.Version=$(VERSION_STRING) -X github.com/eleksir/pekoe/internal/server.GitSHA1=$(GIT_SHA1) -X github.com/eleksir/pekoe/internal/server.GitDirty=$(GIT_DIRTY)

.PHONY: all
all: clean build

.PHONY: build
build:
	CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -trimpath -o $(BINARY_NAME) ./cmd/pekoe

.PHONY: test
test:
	$(GO) test -v -race ./...

# Fuzz targets. `make fuzz` runs every Fuzz* target in the module once for a
# bounded time; override the budget with FUZZTIME (e.g. FUZZTIME=1m).
FUZZTIME ?= 10s

.PHONY: fuzz
fuzz:
	@set -e; \
	for pkg in ./internal/protocol ./internal/glob ./internal/server ./internal/pubsub ./internal/config ./internal/logger; do \
		for tgt in $$($(GO) test $$pkg -list '^Fuzz' 2>/dev/null | grep '^Fuzz'); do \
			echo "== fuzz $$pkg::$$tgt ($(FUZZTIME))"; \
			$(GO) test $$pkg -run '^$$' -fuzz "^$$tgt$$" -fuzztime $(FUZZTIME); \
		done; \
	done

.PHONY: fuzz-long
fuzz-long:
	$(MAKE) fuzz FUZZTIME=2m

.PHONY: clean
clean:
	-rm -f $(BINARY_NAME) $(BINARY_NAME).exe $(BINARY_NAME)-*

.PHONY: build-all
build-all: clean
	@set -e; for plt in $(PLATFORMS); do \
		os=$${plt%%/*}; \
		arch=$${plt##*/}; \
		echo "Building $(BINARY_NAME)-$$os-$$arch"; \
		GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 $(GO) build -ldflags "$(LDFLAGS)" -o $(BINARY_NAME)-$$os-$$arch ./cmd/pekoe; \
	done

.PHONY: lint
lint:
	$(GO) vet ./...
ifneq (,$(shell which golangci-lint 2>/dev/null))
	golangci-lint run
endif

.PHONY: install
install: build
	install -m 755 $(BINARY_NAME) /usr/local/bin/

.PHONY: version
version:
	@echo $(VERSION_STRING)

.PHONY: help
help:
	@echo "Pekoe Makefile"
	@echo ""
	@echo "Available targets:"
	@echo "  all        - Clean and build (default)"
	@echo "  build      - Build the binary"
	@echo "  test       - Run tests with race detection"
	@echo "  fuzz       - Run every fuzz target for FUZZTIME (default 10s)"
	@echo "  fuzz-long  - Run every fuzz target for 2m each"
	@echo "  clean      - Remove built binaries"
	@echo "  build-all  - Cross-compile for all platforms"
	@echo "  lint       - Run linters"
	@echo "  install    - Build and install to PATH"
	@echo "  version    - Show version string"
	@echo "  help       - Show this help message"
	@echo ""
	@echo "Variables:"
	@echo "  VERSION    - Version string (e.g., 1.2.3). Overrides git tag."
	@echo "                Default: git tag or 0 if no tags"
	@echo "  FUZZTIME   - Per-target fuzz budget (e.g., 30s, 2m). Default: 10s"
	@echo ""
	@echo "Current version: $(VERSION_STRING)"
	@echo ""
	@echo "Examples:"
	@echo "  make build VERSION=1.0.0     # Build with specific version"
	@echo "  make build-all VERSION=2.0.0  # Cross-compile with version"
	@echo ""
	@echo "Version: $(VERSION_STRING)"
