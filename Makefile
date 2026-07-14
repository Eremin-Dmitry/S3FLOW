APP := s3flow
MAIN := ./cmd/s3flow
PKG := ./...
VERSION ?= dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -X github.com/Eremin-Dmitry/s3flow/internal/build.version=$(VERSION) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.commit=$(COMMIT) \
	-X github.com/Eremin-Dmitry/s3flow/internal/build.date=$(DATE)

.PHONY: all build test fmt vet tidy clean

all: fmt vet test build

build:
	go build -ldflags "$(LDFLAGS)" -o bin/$(APP) $(MAIN)

test:
	go test -race $(PKG)

fmt:
	gofmt -w cmd internal

vet:
	go vet $(PKG)

tidy:
	go mod tidy

clean:
	rm -rf bin
