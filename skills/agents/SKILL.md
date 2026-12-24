---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (`agy`), DeepSeek Harness (`dsh`), and Gemini/ACP via the Local Agent Protocol (LAP) MCP server (`lap`) and CLI (`agents`). Use to discover and search all local sessions, progressively inspect transcripts and screenshots/artifacts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over .sock UDS, or manage the shared task board. ALWAYS load this skill before coordinating local sessions.
metadata:
  lap-stub: "4"
---
<!-- Installed by "agents skill install" / "agents setup". Remove with "agents skill remove". -->

## Prefer `lap` MCP Tools First (7 Core Tools)

When the `lap` MCP server is connected, **call its 7 core MCP tools directly** instead of shelling out to `agents`:

- **Discover sessions**: `agents_list({includeArchived: true, since: "7d", limit: 25})` (compact Markdown by default; pass `noSync: true` on rapid follow-up calls)
- **Full-text search**: `sessions_search({query: "...", driver, cwd, since, limit: 15})`
- **Progressive read, handoff, inbox & media**: `session_read({sessionUri, view: "summary" | "outline" | "slice" | "files" | "media" | "handoff" | "inbox", includeImages: true})`
- **Subagent spawn & stop**: `agent_spawn({driver, surface, worktree: true, prompt, gateCommand, events, continuous})`, `agent_stop({sessionUri, cleanupWorktree: "auto"})`
- **Send, turn, steer & ack**: `agent_send({sessionUri, mode: "message" | "turn" | "steer" | "ack", message, expectedTurnId, messageIds, events, continuous})`
- **Wait, patrol & durable watch subscriptions**: `agent_wait({sessionUri, timeoutMs, notifyOnComplete: true, continuous: true, events: ["final", "blocker", "milestone", "stall"], includeProgress: false, progressIntervalMs, stallTimeoutMs, action: "wait" | "status" | "list" | "events" | "ack" | "cancel", subscriptionId, ackEventSeq})`

## Proactive Closed-Loop Follow-Up SOP (Authorized Delegation & Monitoring)

Whenever the user authorizes cross-agent delegation or ongoing monitoring, follow all 6 steps automatically:

1. **Task-bound final-only auto-subscribe by default**: `agent_spawn` and `agent_send({mode: "turn"})` (and CLI `agents spawn --bg` / `agents run --session` / `agents send --mode turn`) automatically create a **task-bound** (`continuous: false`) **`final`-only** (`events: ["final", "blocker"]`) watch subscription (`autoSubscribe: true` by default; pass `autoSubscribe: false` / `--auto-subscribe=false` to opt out), delivering only the converged final outcome (`succeeded`|`failed`|`cancelled`|`timed_out`) and genuine user/coordinator blockers (`blocked`) with zero `turn_started`/`turn_paused`/`milestone`/`stall` noise. Explicitly opt into fine-grained events with `events: ["final", "blocker", "milestone", "turn", "lifecycle", "stall", "reply"]` (or `--events ...`) and/or `continuous: true` when live progress patrol is needed. Ordinary `agent_send({mode: "message"})` tracks delivery/read state only and never auto-subscribes; use `agent_wait({sessionUri, notifyOnComplete: true, continuous: true, events: ["final", "blocker", "milestone", "stall"]})` when monitoring external sessions.
2. **Distinguish Delivery vs Wakeup vs Read Ack**: inspect `deliveryActual` (`pushed_live` | `claude_peer_push` | `antigravity_sidecar_push` | `codex_queue_resume` | `codex_queued_only` | `queued_mailbox`), `wakeupTriggered`, and `recipientRead` via `session_read({sessionUri, view: "inbox", messageId, includeAcked: true})`; never claim a queued message was received or woke an idle peer.
3. **Ack once & prevent notification loops**: acknowledge processed inbound messages (`agent_send({sessionUri: <my-uri>, mode: "ack", messageIds: [...]})`) and lifecycle events (`agent_wait({action: "ack", subscriptionId, ackEventSeq})`); never re-execute `read_acked` messages; **never** auto-reply via `agent_send` to automated `[LAP Lifecycle]` `channel="watch"` notifications.
4. **Handle progress, blockers, replies & stalls**: surface `session_blocked` immediately, read `peer_reply`, inspect `slice`/`files` on `stall_detected`, and summarize throttled `turn_progress` milestones.
5. **Verify deliverables before closing (`turn_quiescent` != task done)**: on `turn_quiescent` / `session_quiescent`, inspect actual output, files, and tests (`session_read({sessionUri, view: "summary" | "files" | "slice"})`); if incomplete or failing, send targeted repair instructions via `agent_send` while keeping the subscription active until the user's goal passes acceptance.
6. **Cancel cleanly on closure**: once the goal is verified closed (or aborted), cancel the watch subscription (`agent_wait({action: "cancel", subscriptionId})`) and stop managed worktrees (`agent_stop`).

## CLI Fallback & Full Version-Synced Guide

If `lap` MCP tools are unavailable in your environment, run:

```bash
agents skill # IMPORTANT! do not use | head here. read in full!
```

Quick CLI equivalents:
```bash
agents ls --all --since 7d --limit 30 --json
agents search "query" --json
agents inspect <uri> --view summary --json
agents handoff <uri> --to codex --json
agents spawn --driver codex --worktree --prompt "..." --json
agents wait <uri> --bg --notify <my-uri> --json
```
