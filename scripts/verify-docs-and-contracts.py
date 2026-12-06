#!/usr/bin/env python3
"""Verify LAP docs, skill templates, Fumadocs navigation/links, and v0.1 spec contracts against a live `agents` binary."""

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any


EXPECTED_CORE_TOOLS = {
    "agents_list",
    "sessions_search",
    "session_read",
    "agent_wait",
    "agent_spawn",
    "agent_send",
    "agent_stop",
}

LEGACY_TOOLS = {
    "session_handoff",
    "session_adopt",
    "agent_steer",
    "agent_interrupt",
    "inbox_read",
    "task_board",
    "workflow_run",
    "lap_api_describe",
}


def mcp_fetch_surface(binary: str, env: dict[str, str]) -> dict[str, Any]:
    proc = subprocess.Popen(
        [binary, "mcp"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    assert proc.stdin is not None and proc.stdout is not None

    def send(obj: dict[str, Any]) -> None:
        proc.stdin.write(json.dumps(obj) + "\n")
        proc.stdin.flush()

    def recv_id(expected_id: int) -> dict[str, Any]:
        while True:
            line = proc.stdout.readline()
            if not line:
                err = proc.stderr.read() if proc.stderr else ""
                raise AssertionError(f"MCP server exited before answering id={expected_id}:\n{err}")
            line = line.strip()
            if not line:
                continue
            msg = json.loads(line)
            if "id" not in msg or msg["id"] != expected_id:
                continue
            if "error" in msg and msg["error"] is not None:
                raise AssertionError(f"MCP error for id={expected_id}: {msg['error']}")
            return msg["result"]

    try:
        send({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "verify-docs-and-contracts", "version": "0.1"},
            },
        })
        recv_id(1)
        send({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})

        send({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        tools = recv_id(2).get("tools", [])

        send({"jsonrpc": "2.0", "id": 3, "method": "resources/list", "params": {}})
        resources = recv_id(3).get("resources", [])

        send({"jsonrpc": "2.0", "id": 4, "method": "resources/templates/list", "params": {}})
        templates = recv_id(4).get("resourceTemplates", [])

        send({"jsonrpc": "2.0", "id": 5, "method": "prompts/list", "params": {}})
        prompts = recv_id(5).get("prompts", [])

        return {
            "tools": tools,
            "resources": resources,
            "templates": templates,
            "prompts": prompts,
        }
    finally:
        proc.stdin.close()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def check_mcp_docs_and_skill(repo_root: Path, live_surface: dict[str, Any], errors: list[str]) -> None:
    live_tools = {t["name"] for t in live_surface["tools"]}
    if live_tools != EXPECTED_CORE_TOOLS:
        errors.append(
            f"Live default MCP tools mismatch: expected {sorted(EXPECTED_CORE_TOOLS)}, got {sorted(live_tools)}"
        )

    # 1. Check website/content/docs/(documentation)/mcp.mdx
    mcp_mdx = repo_root / "website/content/docs/(documentation)/mcp.mdx"
    if not mcp_mdx.exists():
        errors.append(f"Missing {mcp_mdx}")
    else:
        mdx_text = mcp_mdx.read_text(encoding="utf-8")
        headed_tools = set(re.findall(r"^###\s+\d+\.\s+`([a-z0-9_]+)`", mdx_text, flags=re.MULTILINE))
        if headed_tools != live_tools:
            errors.append(
                f"mcp.mdx numbered tool headings mismatch: expected {sorted(live_tools)}, found {sorted(headed_tools)}"
            )
        for tool in sorted(live_tools):
            if f"`{tool}`" not in mdx_text:
                errors.append(f"mcp.mdx does not mention live core tool `{tool}`")
        # Check live resources & prompts are documented in mcp.mdx
        for res in live_surface["resources"]:
            uri = res["uri"]
            if uri not in mdx_text:
                errors.append(f"mcp.mdx does not document live MCP resource `{uri}`")
        for tpl in live_surface["templates"]:
            uri_tpl = tpl["uriTemplate"]
            if uri_tpl not in mdx_text:
                errors.append(f"mcp.mdx does not document live MCP resource template `{uri_tpl}`")
        for pr in live_surface["prompts"]:
            p_name = pr["name"]
            if f"`{p_name}`" not in mdx_text:
                errors.append(f"mcp.mdx does not document live MCP prompt `{p_name}`")

    # 2. Check core-go/internal/skill/skill.go
    skill_go = repo_root / "core-go/internal/skill/skill.go"
    if not skill_go.exists():
        errors.append(f"Missing {skill_go}")
    else:
        skill_text = skill_go.read_text(encoding="utf-8")
        for tool in sorted(live_tools):
            if tool not in skill_text:
                errors.append(f"core-go/internal/skill/skill.go does not document live core tool `{tool}`")
        # Verify no legacy/removed tools are listed in the default MCP tool surface of skill.go.
        for lineno, line in enumerate(skill_text.splitlines(), start=1):
            # Allow explicit opt-in mentions mentioning --all-tools or LAP_MCP_ALL_TOOLS.
            if "--all-tools" in line or "LAP_MCP_ALL_TOOLS" in line:
                continue
            for legacy in sorted(LEGACY_TOOLS):
                if re.search(rf"\b{re.escape(legacy)}\b", line):
                    errors.append(
                        f"core-go/internal/skill/skill.go:{lineno} lists legacy/non-default MCP tool `{legacy}` "
                        f"outside an explicit --all-tools note"
                    )

    # 3. Check skills/agents/SKILL.md
    repo_skill_md = repo_root / "skills/agents/SKILL.md"
    if not repo_skill_md.exists():
        errors.append(f"Missing {repo_skill_md}")
    else:
        repo_skill_text = repo_skill_md.read_text(encoding="utf-8")
        if 'lap-stub: "4"' not in repo_skill_text:
            errors.append('skills/agents/SKILL.md missing metadata `lap-stub: "4"`')
        for tool in sorted(live_tools):
            if tool not in repo_skill_text:
                errors.append(f"skills/agents/SKILL.md does not document live core tool `{tool}`")
        for req_tok in ("notifyOnComplete", "continuous", "ack", "cancel"):
            if req_tok not in repo_skill_text:
                errors.append(f"skills/agents/SKILL.md missing required proactive follow-up token `{req_tok}`")
        for lineno, line in enumerate(repo_skill_text.splitlines(), start=1):
            if "--all-tools" in line or "LAP_MCP_ALL_TOOLS" in line:
                continue
            for legacy in sorted(LEGACY_TOOLS):
                if re.search(rf"\b{re.escape(legacy)}\b", line):
                    errors.append(
                        f"skills/agents/SKILL.md:{lineno} lists legacy/non-default MCP tool `{legacy}` "
                        f"outside an explicit --all-tools note"
                    )


def check_meta_json_files(docs_root: Path, errors: list[str]) -> None:
    meta_files = sorted(docs_root.rglob("meta.json"))
    if not meta_files:
        errors.append(f"No meta.json files found under {docs_root}")
        return

    for meta_path in meta_files:
        try:
            data = json.loads(meta_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            errors.append(f"Invalid JSON in {meta_path}: {exc}")
            continue

        pages = data.get("pages")
        if not isinstance(pages, list):
            errors.append(f"{meta_path}: expected 'pages' list")
            continue

        parent = meta_path.parent
        for entry in pages:
            if not isinstance(entry, str):
                errors.append(f"{meta_path}: non-string page entry {entry!r}")
                continue
            # Ignore Fumadocs separators (`---Title---`), rest operator (`...`), and exclusions (`!...`).
            if (entry.startswith("---") and entry.endswith("---")) or entry == "..." or entry.startswith("..."):
                continue
            slug = entry.lstrip("!")
            if not slug:
                continue
            # External link syntax `[Label](https://...)`
            if slug.startswith("[") and "](" in slug:
                continue
            mdx_target = parent / f"{slug}.mdx"
            md_target = parent / f"{slug}.md"
            dir_target = parent / slug
            if not (mdx_target.is_file() or md_target.is_file() or dir_target.is_dir()):
                errors.append(
                    f"{meta_path}: referenced slug {entry!r} does not exist as {mdx_target.name} or subdirectory"
                )


def build_valid_docs_routes(docs_root: Path) -> set[str]:
    routes: set[str] = set()
    for mdx in docs_root.rglob("*.mdx"):
        rel = mdx.relative_to(docs_root)
        parts = [p for p in rel.parts[:-1] if not (p.startswith("(") and p.endswith(")"))]
        stem = mdx.stem
        if stem != "index":
            parts.append(stem)
        route = "/docs" if not parts else "/docs/" + "/".join(parts)
        routes.add(route)
    return routes


def normalize_doc_route(raw_href: str) -> str:
    # Strip query string and anchor fragment, plus trailing slash (except root /docs).
    cleaned = raw_href.split("#", 1)[0].split("?", 1)[0]
    if cleaned != "/docs":
        cleaned = cleaned.rstrip("/")
    return cleaned


def check_internal_docs_links(repo_root: Path, docs_root: Path, errors: list[str]) -> None:
    valid_routes = build_valid_docs_routes(docs_root)
    if "/docs" not in valid_routes:
        errors.append("Expected /docs root route to exist under website/content/docs/")

    scan_files: list[Path] = sorted(docs_root.rglob("*.mdx"))
    src_root = repo_root / "website" / "src"
    if src_root.is_dir():
        scan_files.extend(sorted(src_root.rglob("*.tsx")))
        scan_files.extend(sorted(src_root.rglob("*.ts")))

    # Match markdown links `](/docs...)` and JSX/TSX `href="/docs..."` or `href='/docs...'`
    md_link_re = re.compile(r"\]\((/docs[^)\s\"']*)\)")
    href_re = re.compile(r"""href\s*=\s*["'](/docs[^"'\s]*)["']""")

    for file_path in scan_files:
        text = file_path.read_text(encoding="utf-8")
        # Strip fenced code blocks in MDX so code examples don't false-positive if needed,
        # while still validating real prose/JSX links.
        in_fence = False
        for lineno, line in enumerate(text.splitlines(), start=1):
            stripped = line.lstrip()
            if stripped.startswith("```"):
                in_fence = not in_fence
                continue
            if in_fence and file_path.suffix == ".mdx":
                continue

            found = md_link_re.findall(line) + href_re.findall(line)
            for raw_href in found:
                if "${" in raw_href or "{" in raw_href:
                    continue
                route = normalize_doc_route(raw_href)
                if route not in valid_routes:
                    rel = file_path.relative_to(repo_root)
                    errors.append(
                        f"Broken internal docs link {raw_href!r} (resolved to {route!r}) in {rel}:{lineno}"
                    )


def check_spec_and_api_catalog(repo_root: Path, binary: str, env: dict[str, str], errors: list[str]) -> None:
    schema_path = repo_root / "spec/v0.1/schema.json"
    methods_path = repo_root / "spec/v0.1/methods.json"

    for p in (schema_path, methods_path):
        if not p.is_file():
            errors.append(f"Missing spec file {p}")
            return

    try:
        schema = json.loads(schema_path.read_text(encoding="utf-8"))
        if not isinstance(schema, dict) or "$defs" not in schema:
            errors.append("spec/v0.1/schema.json missing top-level $defs object")
    except json.JSONDecodeError as exc:
        errors.append(f"Invalid JSON in spec/v0.1/schema.json: {exc}")

    try:
        methods_doc = json.loads(methods_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        errors.append(f"Invalid JSON in spec/v0.1/methods.json: {exc}")
        return

    spec_methods = {m["method"] for m in methods_doc.get("methods", []) if isinstance(m, dict) and "method" in m}
    if not spec_methods:
        errors.append("spec/v0.1/methods.json has no methods")
        return

    proc = subprocess.run(
        [binary, "api", "list", "--json"],
        text=True,
        capture_output=True,
        env=env,
        timeout=15,
    )
    if proc.returncode != 0:
        errors.append(f"`agents api list --json` failed (rc={proc.returncode}): {proc.stderr}")
        return

    try:
        live_catalog = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        errors.append(f"Invalid JSON from `agents api list --json`: {exc}")
        return

    live_methods = {m["method"] for m in live_catalog.get("methods", []) if isinstance(m, dict) and "method" in m}
    missing = sorted(spec_methods - live_methods)
    if missing:
        errors.append(f"Methods in spec/v0.1/methods.json missing from `agents api list --json`: {missing}")


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: scripts/verify-docs-and-contracts.py <path-to-agents-binary>", file=sys.stderr)
        return 2

    binary = str(Path(sys.argv[1]).resolve())
    repo_root = Path(__file__).resolve().parent.parent
    docs_root = repo_root / "website" / "content" / "docs"
    errors: list[str] = []

    with tempfile.TemporaryDirectory(prefix="lap-verify-contracts-") as tmp:
        env = os.environ.copy()
        env["LAP_HOME"] = str(Path(tmp) / "lap")
        env["LAP_DISABLE_LIVE_CLI_PROBE"] = "1"
        env.pop("LAP_MCP_ALL_TOOLS", None)

        live_surface = mcp_fetch_surface(binary, env)
        check_mcp_docs_and_skill(repo_root, live_surface, errors)
        check_meta_json_files(docs_root, errors)
        check_internal_docs_links(repo_root, docs_root, errors)
        check_spec_and_api_catalog(repo_root, binary, env, errors)

    if errors:
        print(f"Docs & contracts verification FAILED ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"Docs & contracts verification PASSED "
        f"({len(live_surface['tools'])} core tools, {len(live_surface['resources'])} resources, "
        f"{len(live_surface['templates'])} templates, {len(live_surface['prompts'])} prompts)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
