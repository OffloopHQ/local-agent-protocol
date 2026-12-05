BINARY := bin/agents
VERSION ?= 0.1.0-dev

.PHONY: build test conformance docs-dev docs-build install clean check

build:
	@mkdir -p bin
	go build -ldflags "-X main.version=$(VERSION)" -o $(BINARY) ./core-go/cmd/agents

test:
	go test -race ./...

conformance: build
	python3 conformance/run.py ./$(BINARY)

docs-dev:
	pnpm --dir website dev

docs-build:
	pnpm --dir website build

PREFIX ?= $(HOME)/.local/bin

install: build
	@mkdir -p $(PREFIX)
	rm -f $(PREFIX)/agents
	cp $(BINARY) $(PREFIX)/agents
	chmod 755 $(PREFIX)/agents
	@echo "Installed agents to $(PREFIX)/agents"

check: test conformance
	python3 -m json.tool spec/v0.1/schema.json > /dev/null
	python3 -m json.tool spec/v0.1/methods.json > /dev/null

clean:
	rm -rf bin website/.next website/.source
