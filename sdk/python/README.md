# LAP Python Workflow SDK (`lap_workflow`)

Pure Python 3.10+ `asyncio` SDK with zero third-party dependencies for writing code-driven multi-agent workflows on top of the Local Agent Protocol (`agents`) CLI.

## Environment Variables

- `LAP_AGENTS_BIN`: Path to the `agents` CLI binary (default: `agents`).
- `LAP_WORKFLOW_ARGS`: Optional JSON-encoded dictionary of workflow arguments (read via `workflow_args()`).

## Primitives

- `phase(name)` — Emits structured phase markers (`phase.start` / `phase.end` on `stderr`).
- `agent(prompt=None, *, schema=None, driver="codex", role=None, workspace="shared", model=None, gate=None)` — Returns a lazy `AgentHandle`:
  - Await directly for a single-turn call: `res = await agent("Audit auth.go", schema={...})`
  - Call repeatedly for a stateful multi-turn session:
    ```python
    reviewer = agent("You are a strict security reviewer.", driver="claude-code")
    findings = await reviewer("Review auth.go")
    patch = await reviewer("Propose minimal fixes for the top 2 findings")
    ```
- `parallel(items, fn, max_concurrency=6, fail_fast=True)` — Bounded concurrent execution preserving input order.
- `pipeline(items, fn)` — Sequential execution across items.
- `fanout(items_or_csv, prompt_template, *, driver="codex", schema=None, max_concurrency=6)` — Template-based fan-out over inline dicts or a CSV file.
- `search_transcripts(query, limit=20)` — Queries normalized cross-harness transcripts via SQLite FTS5.
- `handoff(session_uri, target_driver="", budget=4000)` — Generates a token-budgeted cross-harness handoff packet.

## Example

```python
import asyncio
import json
from lap_workflow import agent, fanout, parallel, phase, search_transcripts


async def main() -> None:
    phase("discover")
    prior = await search_transcripts("authentication", limit=5)

    phase("audit")
    files = [{"file": "auth.go"}, {"file": "session.go"}]
    reports = await fanout(
        files,
        "Inspect {file} for token leaks. Prior context: " + str(len(prior)),
        driver="codex",
        schema={
            "type": "object",
            "required": ["file", "risk"],
            "properties": {
                "file": {"type": "string"},
                "risk": {"type": "string", "enum": ["low", "medium", "high"]},
            },
        },
        max_concurrency=4,
    )

    phase("synthesize")
    summary = await agent(
        f"Summarize these audit reports:\n{json.dumps(reports)}",
        driver="claude-code",
    )
    print(json.dumps({"reports": reports, "summary": summary}))


if __name__ == "__main__":
    asyncio.run(main())
```
