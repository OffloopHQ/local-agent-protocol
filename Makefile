BINARY := bin/agents
VERSION ?= 0.1.0-dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
PREFIX ?= $(HOME)/.local/bin
LDFLAGS := -s -w \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.version=$(VERSION) \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.commit=$(COMMIT) \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.date=$(DATE)

.PHONY: build test conformance docs-dev docs-build install release-snapshot clean check

build:
	@mkdir -p bin
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./core-go/cmd/agents

test:
	go test -race ./...

conformance: build
	python3 conformance/run.py ./$(BINARY)

docs-dev:
	pnpm --dir website dev

docs-build:
	pnpm --dir website build

install: build
	@mkdir -p $(PREFIX)
	install -m 0755 $(BINARY) $(PREFIX)/.agents.new
	mv -f $(PREFIX)/.agents.new $(PREFIX)/agents
	@echo "Installed agents to $(PREFIX)/agents"

release-snapshot:
	goreleaser check
	goreleaser release --snapshot --clean

check: test conformance
	python3 -m json.tool spec/v0.1/schema.json > /dev/null
	python3 -m json.tool spec/v0.1/methods.json > /dev/null

clean:
	rm -rf bin dist website/.next website/.source
