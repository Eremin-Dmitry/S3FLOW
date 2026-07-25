APP := s3flow
MAIN := ./cmd/s3flow
PKG := ./...
GO ?= go
GOFMT ?= gofmt
GOVULNCHECK ?= govulncheck
VERSION ?= dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
DATE ?= $(shell git show -s --format=%cI HEAD 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)
SOURCE_DATE_EPOCH ?= $(shell git show -s --format=%ct HEAD 2>/dev/null || echo 0)
DIST_DIR ?= dist
GOOS_NAME := $(shell $(GO) env GOOS)
GOARCH_NAME := $(shell $(GO) env GOARCH)
ARCHIVE := $(DIST_DIR)/$(APP)_$(VERSION)_$(GOOS_NAME)_$(GOARCH_NAME).tar.gz
LDFLAGS := -X github.com/Eremin-Dmitry/s3flow/internal/build.version=$(VERSION) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.commit=$(COMMIT) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.date=$(DATE)
BUILD_FLAGS := -trimpath -buildvcs=false -ldflags "$(LDFLAGS)"

.PHONY: all check build test integration security fmt fmt-check vet tidy \
	dist checksums reproducible clean

all: check

check: fmt-check vet test build

build:
	mkdir -p bin
	$(GO) build $(BUILD_FLAGS) -o bin/$(APP) $(MAIN)

test:
	$(GO) test -race -count=1 $(PKG)

integration:
	$(GO) test -tags=integration -count=1 ./internal/app

security:
	$(GO) mod verify
	$(GOVULNCHECK) $(PKG)

fmt:
	$(GOFMT) -w cmd internal pkg

fmt-check:
	@test -z "$$($(GOFMT) -l cmd internal pkg)" || \
		($(GOFMT) -l cmd internal pkg && exit 1)

vet:
	$(GO) vet $(PKG)

tidy:
	$(GO) mod tidy

dist: build
	mkdir -p $(DIST_DIR)
	$(GO) run ./cmd/s3flow-package \
		-input bin/$(APP) \
		-output $(ARCHIVE) \
		-name $(APP) \
		-source-date-epoch $(SOURCE_DATE_EPOCH)

checksums: dist
	cd $(DIST_DIR) && shasum -a 256 *.tar.gz > SHA256SUMS

reproducible:
	@temporary="$$(mktemp -d)"; \
	trap 'rm -rf "$$temporary"' EXIT; \
	$(GO) build $(BUILD_FLAGS) -o "$$temporary/first" $(MAIN); \
	$(GO) build $(BUILD_FLAGS) -o "$$temporary/second" $(MAIN); \
	cmp "$$temporary/first" "$$temporary/second"; \
	$(GO) run ./cmd/s3flow-package \
		-input "$$temporary/first" \
		-output "$$temporary/first.tar.gz" \
		-name $(APP) \
		-source-date-epoch $(SOURCE_DATE_EPOCH); \
	$(GO) run ./cmd/s3flow-package \
		-input "$$temporary/second" \
		-output "$$temporary/second.tar.gz" \
		-name $(APP) \
		-source-date-epoch $(SOURCE_DATE_EPOCH); \
	cmp "$$temporary/first.tar.gz" "$$temporary/second.tar.gz"

clean:
	rm -rf bin dist
