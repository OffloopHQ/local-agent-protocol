BINARY := bin/agents
VERSION ?= 0.1.0-dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
PREFIX ?= $(HOME)/.local/bin
LDFLAGS := -s -w \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.version=$(VERSION) \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.commit=$(COMMIT) \
	-X github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo.date=$(DATE)

.PHONY: build vet test conformance verify-contracts verify-telic test-sdks cross-build dogfood docs-dev docs-build install release-snapshot clean check

build:
	@mkdir -p bin
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./core-go/cmd/agents

vet:
	go vet ./...

test:
	go test -race ./...

conformance: build
	python3 conformance/run.py ./$(BINARY)

verify-contracts: build
	python3 scripts/verify-docs-and-contracts.py ./$(BINARY)

verify-telic: build
	LAP_AGENTS_BIN=$(CURDIR)/$(BINARY) python3 verification/telic/run.py --agents-bin ./$(BINARY)
	LAP_AGENTS_BIN=$(CURDIR)/$(BINARY) python3 -m unittest discover -s verification/telic -p 'test_*.py' -v

test-sdks: build
	LAP_AGENTS_BIN=$(CURDIR)/$(BINARY) python3 -m unittest discover -s sdk/python -p 'test_*.py' -v
	if node -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 23 ? 0 : 1)'; then \
		LAP_AGENTS_BIN=$(CURDIR)/$(BINARY) node --test sdk/typescript/test_sdk.mjs; \
	else \
		LAP_AGENTS_BIN=$(CURDIR)/$(BINARY) node --experimental-strip-types --test sdk/typescript/test_sdk.mjs; \
	fi

cross-build:
	@set -eu; \
	tmpdir="$$(mktemp -d)"; \
	trap 'rm -rf "$$tmpdir"' EXIT HUP INT TERM; \
	for target in darwin/arm64 darwin/amd64 linux/amd64 linux/arm64 windows/amd64; do \
		goos="$${target%/*}"; \
		goarch="$${target#*/}"; \
		ext=""; \
		if [ "$$goos" = "windows" ]; then ext=".exe"; fi; \
		echo "Building $$goos/$$goarch..."; \
		CGO_ENABLED=0 GOOS="$$goos" GOARCH="$$goarch" go build -trimpath -ldflags "$(LDFLAGS)" -o "$$tmpdir/agents_$${goos}_$${goarch}$${ext}" ./core-go/cmd/agents; \
	done

dogfood: build
	python3 scripts/dogfood.py ./$(BINARY)

docs-dev:
	pnpm --dir website dev

docs-build:
	pnpm --dir website build

install: build
	@mkdir -p $(PREFIX)
	install -m 0755 $(BINARY) $(PREFIX)/.agents.new
	mv -f $(PREFIX)/.agents.new $(PREFIX)/agents
	@$(PREFIX)/agents skill install --if-present
	@echo "Installed agents to $(PREFIX)/agents"

release-snapshot:
	goreleaser check
	goreleaser release --snapshot --clean

check: vet test conformance verify-contracts verify-telic test-sdks
	python3 -m json.tool spec/v0.1/schema.json > /dev/null
	python3 -m json.tool spec/v0.1/methods.json > /dev/null
	bash -n scripts/install.sh

clean:
	rm -rf bin dist website/.next website/.source
