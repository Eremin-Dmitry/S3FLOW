APP := s3flow
MAIN := ./cmd/s3flow
PKG := ./...
GO ?= go
GOFMT ?= gofmt
VERSION ?= dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -X github.com/Eremin-Dmitry/s3flow/internal/build.version=$(VERSION) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.commit=$(COMMIT) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.date=$(DATE)

.PHONY: all check build test fmt fmt-check vet tidy clean

all: check

check: fmt-check vet test build

build:
	mkdir -p bin
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(APP) $(MAIN)

test:
	$(GO) test -race -count=1 $(PKG)

fmt:
	$(GOFMT) -w cmd internal pkg

fmt-check:
	@test -z "$$($(GOFMT) -l cmd internal pkg)" || \
		($(GOFMT) -l cmd internal pkg && exit 1)

vet:
	$(GO) vet $(PKG)

tidy:
	$(GO) mod tidy

clean:
	rm -rf bin
