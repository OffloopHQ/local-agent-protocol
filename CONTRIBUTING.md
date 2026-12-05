# Contributing to Local Agent Protocol (LAP)

We welcome protocol proposals, new harness drivers, conformance fixtures, and CLI/docs improvements.

## Ways to Contribute

1. **Add a Declarative Driver Manifest (15 minutes)**
   - For any ACP-compatible coding agent, add a YAML manifest under `drivers/manifests/`.
2. **Add a Transcript Parser or Golden Fixture (1 hour)**
   - Add anonymized sample logs under `conformance/fixtures/` and implement `TranscriptDriver` so sessions from that harness become searchable and handoff-ready.
3. **Build an Out-of-Process Driver (Any Language)**
   - Implement the LAP Driver JSON-RPC 2.0 stdio contract in TypeScript, Python, Go, or Rust.
4. **Propose Protocol Changes via LEPs**
   - Substantial protocol changes (new core RPC methods, error codes, state transitions, or storage migrations) start with a LEP under `leps/` using `leps/LEP-0000-template.md`.
   - Experimental vendor extensions live under `_ext/<vendor>/*` before graduation.

## Local Development

```bash
make test          # Run Go unit tests
make build         # Build bin/agents
make conformance   # Run language-agnostic black-box conformance suite
make docs-build    # Build the Fumadocs site
```

All commits should use clear English commit messages and pass `make test` and `make conformance`.
