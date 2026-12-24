package skill

import "fmt"

// StubMarkdown returns the canonical Version-Synced Skill Stub installed at
// ~/.agents/skills/agents/SKILL.md (and optionally ~/.claude/skills/agents/SKILL.md).
// skills/agents/SKILL.md in the repository MUST remain byte-for-byte identical to this output.
func StubMarkdown() string {
	return `---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (` + "`agy`" + `), DeepSeek Harness (` + "`dsh`" + `), and Gemini/ACP via the Local Agent Protocol (LAP) MCP server (` + "`lap`" + `) and CLI (` + "`agents`" + `). Use to discover and search all local sessions, progressively inspect transcripts and screenshots/artifacts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over .sock UDS, or manage the shared task board. ALWAYS load this skill before coordinating local sessions.
metadata:
  lap-stub: "4"
---
<!-- Installed by "agents skill install" / "agents setup". Remove with "agents skill remove". -->

## Prefer ` + "`lap`" + ` MCP Tools First (7 Core Tools)

When the ` + "`lap`" + ` MCP server is connected, **call its 7 core MCP tools directly** instead of shelling out to ` + "`agents`" + `:

- **Discover sessions**: ` + "`agents_list({includeArchived: true, since: \"7d\", limit: 25})`" + ` (compact Markdown by default; pass ` + "`noSync: true`" + ` on rapid follow-up calls)
- **Full-text search**: ` + "`sessions_search({query: \"...\", driver, cwd, since, limit: 15})`" + `
- **Progressive read, handoff, inbox & media**: ` + "`session_read({sessionUri, view: \"summary\" | \"outline\" | \"slice\" | \"files\" | \"media\" | \"handoff\" | \"inbox\", includeImages: true})`" + `
- **Subagent spawn & stop**: ` + "`agent_spawn({driver, surface, worktree: true, prompt, gateCommand, events, continuous})`" + `, ` + "`agent_stop({sessionUri, cleanupWorktree: \"auto\"})`" + `
- **Send, turn, steer & ack**: ` + "`agent_send({sessionUri, mode: \"message\" | \"turn\" | \"steer\" | \"ack\", message, expectedTurnId, messageIds, events, continuous})`" + `
- **Wait, patrol & durable watch subscriptions**: ` + "`agent_wait({sessionUri, timeoutMs, notifyOnComplete: true, continuous: true, events: [\"final\", \"blocker\", \"milestone\", \"stall\"], includeProgress: false, progressIntervalMs, stallTimeoutMs, action: \"wait\" | \"status\" | \"list\" | \"events\" | \"ack\" | \"cancel\", subscriptionId, ackEventSeq})`" + `

## Proactive Closed-Loop Follow-Up SOP (Authorized Delegation & Monitoring)

Whenever the user authorizes cross-agent delegation or ongoing monitoring, follow all 6 steps automatically:

1. **Task-bound final-only auto-subscribe by default**: ` + "`agent_spawn`" + ` and ` + "`agent_send({mode: \"turn\"})`" + ` (and CLI ` + "`agents spawn --bg`" + ` / ` + "`agents run --session`" + ` / ` + "`agents send --mode turn`" + `) automatically create a **task-bound** (` + "`continuous: false`" + `) **` + "`final`" + `-only** (` + "`events: [\"final\", \"blocker\"]`" + `) watch subscription (` + "`autoSubscribe: true`" + ` by default; pass ` + "`autoSubscribe: false`" + ` / ` + "`--auto-subscribe=false`" + ` to opt out), delivering only the converged final outcome (` + "`succeeded`" + `|` + "`failed`" + `|` + "`cancelled`" + `|` + "`timed_out`" + `) and genuine user/coordinator blockers (` + "`blocked`" + `) with zero ` + "`turn_started`" + `/` + "`turn_paused`" + `/` + "`milestone`" + `/` + "`stall`" + ` noise. Explicitly opt into fine-grained events with ` + "`events: [\"final\", \"blocker\", \"milestone\", \"turn\", \"lifecycle\", \"stall\", \"reply\"]`" + ` (or ` + "`--events ...`" + `) and/or ` + "`continuous: true`" + ` when live progress patrol is needed. Ordinary ` + "`agent_send({mode: \"message\"})`" + ` tracks delivery/read state only and never auto-subscribes; use ` + "`agent_wait({sessionUri, notifyOnComplete: true, continuous: true, events: [\"final\", \"blocker\", \"milestone\", \"stall\"]})`" + ` when monitoring external sessions.
2. **Distinguish Delivery vs Wakeup vs Read Ack**: inspect ` + "`deliveryActual`" + ` (` + "`pushed_live`" + ` | ` + "`claude_peer_push`" + ` | ` + "`antigravity_sidecar_push`" + ` | ` + "`codex_queue_resume`" + ` | ` + "`codex_queued_only`" + ` | ` + "`queued_mailbox`" + `), ` + "`wakeupTriggered`" + `, and ` + "`recipientRead`" + ` via ` + "`session_read({sessionUri, view: \"inbox\", messageId, includeAcked: true})`" + `; never claim a queued message was received or woke an idle peer.
3. **Ack once & prevent notification loops**: acknowledge processed inbound messages (` + "`agent_send({sessionUri: <my-uri>, mode: \"ack\", messageIds: [...]})`" + `) and lifecycle events (` + "`agent_wait({action: \"ack\", subscriptionId, ackEventSeq})`" + `); never re-execute ` + "`read_acked`" + ` messages; **never** auto-reply via ` + "`agent_send`" + ` to automated ` + "`[LAP Lifecycle]`" + ` ` + "`channel=\"watch\"`" + ` notifications.
4. **Handle progress, blockers, replies & stalls**: surface ` + "`session_blocked`" + ` immediately, read ` + "`peer_reply`" + `, inspect ` + "`slice`" + `/` + "`files`" + ` on ` + "`stall_detected`" + `, and summarize throttled ` + "`turn_progress`" + ` milestones.
5. **Verify deliverables before closing (` + "`turn_quiescent`" + ` != task done)**: on ` + "`turn_quiescent`" + ` / ` + "`session_quiescent`" + `, inspect actual output, files, and tests (` + "`session_read({sessionUri, view: \"summary\" | \"files\" | \"slice\"})`" + `); if incomplete or failing, send targeted repair instructions via ` + "`agent_send`" + ` while keeping the subscription active until the user's goal passes acceptance.
6. **Cancel cleanly on closure**: once the goal is verified closed (or aborted), cancel the watch subscription (` + "`agent_wait({action: \"cancel\", subscriptionId})`" + `) and stop managed worktrees (` + "`agent_stop`" + `).

## CLI Fallback & Full Version-Synced Guide

If ` + "`lap`" + ` MCP tools are unavailable in your environment, run:

` + "```bash" + `
agents skill # IMPORTANT! do not use | head here. read in full!
` + "```" + `

Quick CLI equivalents:
` + "```bash" + `
agents ls --all --since 7d --limit 30 --json
agents search "query" --json
agents inspect <uri> --view summary --json
agents handoff <uri> --to codex --json
agents spawn --driver codex --worktree --prompt "..." --json
agents wait <uri> --bg --notify <my-uri> --json
` + "```" + `
`
}

// FullGuide prints the version-exact usage guide directly from the installed `agents` binary.
func FullGuide(version string) string {
	return fmt.Sprintf(`# Local Agent Protocol (LAP v0.1, %s) — MCP & CLI Guide

LAP coordinates local coding agents across **Codex (CLI + Desktop)**, **Claude Code (CLI + Desktop Code Tab & Cowork)**, **OpenCode**, **Google Antigravity (App, IDE & `+"`agy`"+` CLI)**, **DeepSeek Harness (`+"`dsh`"+` CLI + Desktop)**, and **ACP harnesses (Gemini CLI)** with **zero global resident daemon**:
- **Tier 1 (Live Peer Control)**: Each managed session owns an ephemeral Unix Domain Socket (`+"`.sock`"+`) in `+"`$XDG_RUNTIME_DIR/lap/`"+` (Linux), `+"`$TMPDIR/lap-<uid>/`"+` (macOS, `+"`0600`"+`), or `+"`%%TEMP%%\\lap-<user>\\`"+` (Windows `+"`AF_UNIX`"+`).
- **Tier 2 (Durable Control Plane)**: SQLite WAL + FTS5 at `+"`~/.agents/lap/state.db`"+` (override with `+"`LAP_HOME`"+`).

## 1. Execution Mode Priority

1. **LAP MCP Tools (Preferred whenever `+"`lap`"+` MCP server is connected)**:
   Fast, token-budgeted Markdown responses by default (`+"`format: \"markdown\"`"+`, or `+"`format: \"json\"`"+` for flattened JSON), built-in 15s sync TTL, MCP progress notifications, and native multimodal `+"`ImageContent`"+` + `+"`ResourceLink`"+` support for session screenshots and artifacts:
   - `+"`agents_list`"+` (`+"`includeArchived`"+`, `+"`since`"+`, `+"`driver`"+`, `+"`cwd`"+`, `+"`limit`"+`, `+"`cursor`"+`, `+"`noSync`"+`)
   - `+"`sessions_search`"+` (`+"`query`"+`, `+"`driver`"+`, `+"`cwd`"+`, `+"`since`"+`, `+"`limit`"+`)
   - `+"`session_read`"+` (`+"`sessionUri`"+`, `+"`view: \"summary\"|\"outline\"|\"slice\"|\"files\"|\"media\"|\"handoff\"|\"inbox\"`"+`, `+"`turnStart`"+`, `+"`turnEnd`"+`, `+"`maxChars`"+`, `+"`includeImages`"+`, `+"`messageId`"+`, `+"`includeAcked`"+`)
   - `+"`agent_wait`"+` (`+"`sessionUri`"+`, `+"`timeoutMs`"+`, `+"`notifyOnComplete`"+`, `+"`notifySessionUri`"+`, `+"`continuous`"+`, `+"`includeProgress`"+`, `+"`progressIntervalMs`"+`, `+"`stallTimeoutMs`"+`, `+"`action: \"wait\"|\"status\"|\"list\"|\"events\"|\"ack\"|\"cancel\"`"+`, `+"`subscriptionId`"+`, `+"`ackEventSeq`"+`)
   - `+"`agent_spawn`"+`, `+"`agent_send`"+` (`+"`mode: \"message\"|\"turn\"|\"steer\"|\"ack\"`"+`, `+"`message`"+`, `+"`delivery: \"auto\"|\"push\"|\"queue\"`"+`, `+"`idempotencyKey`"+`, `+"`expectedTurnId`"+`, `+"`messageIds`"+`), `+"`agent_stop`"+`
   - Need legacy CLI-overlap MCP aliases? Start the server with `+"`agents mcp --all-tools`"+` (or `+"`LAP_MCP_ALL_TOOLS=1`"+`).
   - MCP Resources & Templates: `+"`lap://inbox/unread`"+`, `+"`lap://{driver}/{id}`"+`, `+"`lap://{driver}/{id}/files`"+`, `+"`lap://{driver}/{id}/media/{name}`"+`
   - MCP Prompts: `+"`weekly_recap`"+`, `+"`cross_agent_handoff`"+`, `+"`parallel_worktree_fix`"+`
2. **CLI Fallback (`+"`agents ... --json`"+`)**:
   Use when running in a shell-only environment without MCP configured.
3. **Single-Pass Code-Driven Workflows (Best for Multi-Step / Fan-Out)**:
   `+"```bash" + `
   agents workflow run pipeline.yaml --json
   agents workflow fanout --input items.csv --driver codex --concurrency 4 --prompt "Audit {{row.file}}" --json
   ` + "```" + `

## 2. Proactive Closed-Loop Follow-Up Playbook (Authorized Delegation & Monitoring)

Whenever the user authorizes cross-agent delegation or ongoing follow-up, execute the full 6-step closed loop without waiting to be reminded:

1. **Task-bound final-only auto-subscribe by default**: `+"`agent_spawn`"+` and `+"`agent_send({mode: \"turn\"})`"+` (and CLI `+"`agents spawn --bg`"+` / `+"`agents run --session`"+` / `+"`agents send --mode turn`"+`) automatically create a task-bound (`+"`continuous: false`"+`), final-only (`+"`events: [\"final\", \"blocker\"]`"+`) watch (`+"`autoSubscribe: true`"+` by default; opt out via `+"`autoSubscribe: false`"+` / `+"`--auto-subscribe=false`"+`) and return `+"`subscriptionId`"+`, `+"`eventFilter`"+`, and delivery state in the launch receipt. Opt into intermediate `+"`milestone`"+`/`+"`turn`"+`/`+"`lifecycle`"+`/`+"`stall`"+`/`+"`reply`"+` notifications explicitly via `+"`events`"+` / `+"`--events`"+` (or `+"`continuous: true`"+` / `+"`--continuous`"+`). Ordinary `+"`agent_send({mode: \"message\"})`"+` tracks delivery/read state only and never auto-subscribes.
2. **Distinguish Delivery vs Wakeup vs Read Ack**: check `+"`deliveryActual`"+` (`+"`pushed_live`"+` | `+"`claude_peer_push`"+` | `+"`antigravity_sidecar_push`"+` | `+"`codex_queue_resume`"+` | `+"`codex_queued_only`"+` | `+"`queued_mailbox`"+`), `+"`wakeupTriggered`"+`, and `+"`recipientRead`"+` via `+"`session_read({sessionUri, view: \"inbox\", messageId, includeAcked: true})`"+`. Never claim a queued message woke an idle recipient.
3. **Ack once & prevent notification loops**: acknowledge processed inbound mail (`+"`agent_send({sessionUri: <my-uri>, mode: \"ack\", messageIds: [...]})`"+`) and lifecycle events (`+"`agent_wait({action: \"ack\", subscriptionId, ackEventSeq})`"+`). Never re-execute `+"`read_acked`"+` messages and **never** auto-reply via `+"`agent_send`"+` to automated `+"`[LAP Lifecycle]`"+` `+"`channel=\"watch\"`"+` notifications.
4. **Handle progress, blockers, replies & stalls**: surface `+"`session_blocked`"+` immediately, read `+"`peer_reply`"+`, inspect `+"`slice`"+`/`+"`files`"+` on `+"`stall_detected`"+`, and summarize throttled `+"`turn_progress`"+` milestones.
5. **Verify deliverables before closing (`+"`turn_quiescent`"+` != task done)**: on `+"`turn_quiescent`"+` / `+"`session_quiescent`"+`, inspect actual output, touched files, and tests (`+"`session_read(view=\"summary\"|\"files\"|\"slice\")`"+`). If incomplete or failing, send targeted repair instructions via `+"`agent_send`"+` while keeping the subscription active until the user's goal passes acceptance.
6. **Cancel cleanly on closure**: once the goal passes acceptance (or is aborted), cancel the subscription (`+"`agent_wait({action: \"cancel\", subscriptionId})`"+`) and stop managed worktrees (`+"`agent_stop`"+`).

### Honest Cross-OS & Cross-Surface Wakeup Capability Matrix

On `+"`delivery: \"auto\"`"+`, LAP negotiates the strongest host-sanctioned live delivery path (`+"`live_socket_push`"+` -> `+"`claude_peer_push`"+` -> `+"`antigravity_sidecar_push`"+` -> `+"`codex_queue_resume`"+` -> official lifecycle hooks -> durable `+"`queued_mailbox`"+`), deduplicates retries via `+"`idempotencyKey`"+`, and returns honest `+"`deliveryActual`"+`, `+"`wakeupTriggered`"+`, `+"`recipientRead`"+`, and `+"`recoveryHint`"+`.

| Target / Subscriber Host | OS Support | `+"`observationMode`"+` | `+"`wakeupCapability`"+` | `+"`canWakeFromIdle`"+` | Practical Follow-Up Behavior |
| --- | --- | --- | --- | --- | --- |
| LAP-managed `+"`PeerHost`"+` (`+"`.sock`"+`) | macOS, Linux, Windows (`+"`AF_UNIX`"+`) | `+"`native_push`"+` | `+"`live_socket_push`"+` | `+"`true`"+` | Instant live push & wakeup over ephemeral Peer UDS (zero global daemon). |
| Claude Code CLI / Desktop Code Tab (live peer) | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`claude_peer_push`"+` | `+"`true`"+` | Wakes idle Claude Desktop Code Tabs & CLI sessions directly via official `+"`claude mcp serve`"+` (`+"`SendMessage`"+`); set `+"`\"crossSessionInbound\": \"accept\"`"+` in `+"`~/.claude/settings.json`"+` for zero-approval wakeup; `+"`surface: \"desktop\"`"+` spawns new Desktop sessions. |
| Codex CLI / Desktop (attached) | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`codex_queue_resume`"+` | `+"`true`"+` (when resume succeeds) | Active turns use turn/steer on the owning app-server. Idle wakeup on `+"`delivery: \"auto\"`"+` via `+"`codex queue --resume`"+`; honestly downgrades to `+"`codex_queued_only`"+` (`+"`wakeupTriggered=false`"+`) if resume cannot wake. |
| Claude Code (stopped / hook-only fallback) | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`claude_hook_next_turn`"+` | `+"`false`"+` | `+"`agents setup --claude`"+` wires `+"`SessionStart`"+`/`+"`UserPromptSubmit`"+`/`+"`PreToolUse`"+`/`+"`Stop`"+` hooks in `+"`~/.claude/settings.json`"+`; continues before idle on `+"`Stop`"+` with anti-loop guard. |
| Antigravity App (opt-in Sidecar enabled) | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`antigravity_sidecar_push`"+` | `+"`true`"+` | Wakes idle App conversations via the user-enabled `+"`LAP Peer Wakeup Bridge`"+` Sidecar (`+"`agentapi send-message`"+`, App only); LAP never auto-writes `+"`config.json`"+`; `+"`recipientRead`"+` stays `+"`false`"+` until acknowledged. |
| Antigravity App / IDE / `+"`agy`"+` CLI (`+"`hooks.json`"+`) | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`antigravity_hook_next_turn`"+` | `+"`false`"+` | Injects unread mail on `+"`SessionStart`"+`/`+"`PreInvocation`"+` and continues before idle on `+"`Stop`"+` via `+"`agents hook-check`"+`; cannot wake an already-idle conversation externally. |
| Antigravity IDE / App (no Sidecar) / OpenCode / DeepSeek Harness / Gemini CLI | macOS, Linux, Windows | `+"`polled_degraded`"+` | `+"`none`"+` | `+"`false`"+` | Durable SQLite mailbox; inspect via `+"`session_read(view=\"inbox\")`"+` or replay `+"`agent_wait(action=\"events\")`"+`. |

## 3. CLI Fallback Reference: Discovery, Search & Progressive Inspection

` + "```bash" + `
# Refresh local host index (watermarked incremental sync)
agents sync --json
agents sync --full --json                # Optional: backfill full-text FTS5 for every historical JSONL

# List sessions (flattened JSON without raw capabilitiesJson)
agents ls --json
agents ls --all --since 7d --limit 30 --json
agents ls --all --driver antigravity --since 24h --limit 20 --json
agents ls --all --driver codex --cwd myrepo --json
agents ls --all --include-subagents --json

# Cross-harness FTS5 search
agents search "token refresh" --limit 10 --json

# Progressive transcript disclosure (NEVER cat raw ~/.codex, ~/.claude, or ~/.gemini/antigravity JSONL files!)
agents inspect <session-uri> --view summary --json
agents inspect <session-uri> --view outline --json
agents inspect <session-uri> --view slice --turns 1:5 --json
agents inspect <session-uri> --view files --json
agents inspect <session-uri> --view media --json

# Generate a bounded cross-harness handoff packet (includes git diff --stat & touched files)
agents handoff <session-uri> --to codex --budget 2500 --json
` + "```" + `

## 4. Spawning, Worktree Isolation, Patrol Subscriptions & Optimistic Steering

` + "```bash" + `
# Isolated parallel write subagent in its own Git worktree (branch prefix lap/)
agents spawn --driver codex --worktree --prompt "Fix failing unit tests" --json
agents stop <session-uri> --cleanup auto --json   # Prunes clean worktree; preserves dirty/committed worktree

# Detached background peer hosted on its own 0600 .sock UDS
agents spawn --driver claude-code --bg --prompt "Refactor auth module" --json
# Mid-turn steering REQUIRES expectedTurnId (--turn) for optimistic concurrency:
agents steer <session-uri> "Keep backward-compatible API" --turn <turnId> --json
agents interrupt <session-uri> --json
agents stop <session-uri> --json

# Durable background patrol & lifecycle event management
agents wait <target-uri> --bg --notify <my-uri> --progress-interval 60s --stall-timeout 180s --json
agents wait <target-uri> --events --json
agents wait --ack-seq <seq> --subscription <sub-id> --json
agents wait --cancel --subscription <sub-id> --json

# Asynchronous peer mailbox & task board
agents send <target-uri> "Schema updated in PR #42" --from lap://codex/main --json
agents inbox <my-uri> --ack --json

# Adopt a legacy/desktop session (Codex queue/resume/fork, Claude --resume/--desktop, OpenCode attach, Antigravity CLI --resume — surface=cli only; App/IDE UUIDs use Sidecar message push or handoff + spawn)
agents adopt <session-uri> --on-conflict queue --prompt "Continue with tests" --json
` + "```" + `

## 5. Setup, Diagnostics & Self-Describing RPC Schema

` + "```bash" + `
agents doctor --json                     # Detect harnesses, deliveryReadiness matrix & DB health
agents setup --all --json                # Wire Skill + Claude/Codex/Antigravity MCP, Hooks & opt-in Sidecar
agents setup --if-present --json         # Refresh existing Skill, hooks & Sidecar in place after upgrades (no new opt-ins)
agents skill install --if-present        # Refresh existing installed Skill stubs in place (no-op if absent)
agents api list --json                   # List all LAP v0.1 JSON-RPC methods
agents api describe turn.steer           # Inspect exact schema & error codes
` + "```" + `

## 6. Critical Rules & Pitfalls to Avoid

- **Never read vendor internals directly**: Do NOT write to `+"`~/.codex/state_*.sqlite`"+` or `+"`~/.gemini/antigravity/conversation_summaries.db`"+`, and never read `+"`~/.claude/**/*.key`"+` or `+"`~/.gemini/**/oauth_creds.json`"+`. Let LAP MCP tools or `+"`agents sync`"+` / `+"`agents inspect`"+` handle read-only access safely.
- **Always pass `+"`expectedTurnId`"+` / `+"`--turn <turnId>`"+` on steer**: If the turn already finished, LAP returns `+"`rejected_turn_ended`"+` rather than silently corrupting the next turn.
- **Always use `+"`worktree: true`"+` / `+"`--worktree`"+` for concurrent writers**: Clean worktrees are auto-pruned on stop (`+"`auto`"+`); dirty worktrees are preserved and returned in `+"`worktreeArtifact`"+`.
- **Use `+"`noSync: true`"+` / `+"`--no-sync`"+` on rapid follow-up reads** once you have just synced in the same turn.
`, version)
}
