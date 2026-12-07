'use client';

import { motion } from 'motion/react';
import { useState } from 'react';
import { WindowShell } from '@/offloop/browser-shell';
import { Button } from '@/offloop/button';
import { uiMotionSpring } from '@/offloop/motion';

type InstallTab = 'brew' | 'mcp' | 'install' | 'skill';

const installOptions: Record<
  InstallTab,
  { label: string; command: string; hint: string }
> = {
  brew: {
    label: 'Homebrew (Recommended)',
    command: 'brew install OffloopHQ/tap/agents',
    hint: 'GoReleaser-managed Homebrew Cask for macOS & Linux · includes shell completions',
  },
  mcp: {
    label: 'Connect MCP',
    command: 'agents setup --all',
    hint: 'Registers the local lap MCP server + Skill in Claude Code, Codex, and Antigravity',
  },
  install: {
    label: 'Shell Script',
    command:
      'curl -fsSL https://github.com/OffloopHQ/local-agent-protocol/releases/latest/download/install.sh | sh',
    hint: 'SHA-256 verified release installer · atomic install to ~/.local/bin/agents',
  },
  skill: {
    label: 'Agent Skill',
    command: 'npx skills add OffloopHQ/local-agent-protocol',
    hint: 'Lightweight progressive Skill stub for Claude Code, Codex, OpenCode & Antigravity',
  },
};

export function InstallCommandBar() {
  const [tab, setTab] = useState<InstallTab>('brew');
  const [copied, setCopied] = useState(false);

  const active = installOptions[tab];

  async function handleCopy() {
    try {
      await navigator.clipboard.writeText(active.command);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      // Clipboard API unavailable
    }
  }

  return (
    <div className="w-full rounded-24 bg-text-strong-950/[0.035] p-2 text-left">
      <div className="flex items-center justify-between gap-x-4 px-1 pb-2 pt-0.5">
        <div
          className="flex min-w-0 flex-wrap items-center gap-1"
          role="group"
          aria-label="Install method"
        >
          {(Object.keys(installOptions) as InstallTab[]).map((key) => (
            <Button
              key={key}
              variant="ghost"
              size="xs"
              className="shrink-0"
              aria-pressed={tab === key}
              selected={tab === key}
              onClick={() => {
                setTab(key);
                setCopied(false);
              }}
            >
              {installOptions[key].label}
            </Button>
          ))}
        </div>
        <p className="px-2 text-paragraph-13 text-text-soft-500 max-md:hidden">{active.hint}</p>
      </div>

      <div className="flex items-center gap-3 rounded-16 bg-bg-white-0 py-2 pl-4 pr-2 shadow-regular-xs">
        <div className="no-scrollbar flex min-w-0 flex-1 items-center gap-3 overflow-x-auto">
          <span className="select-none font-mono text-[12.5px] text-text-soft-400">$</span>
          <code className="whitespace-nowrap font-mono text-[12px] text-text-strong-950 sm:text-[12.5px]">
            {active.command}
          </code>
        </div>
        <Button
          variant="primary"
          size="xs"
          shape="pill"
          className="w-[72px] shrink-0"
          onClick={handleCopy}
          aria-live="polite"
        >
          {copied ? 'Copied' : 'Copy'}
        </Button>
      </div>
      <p className="px-3 pb-1 pt-2.5 text-paragraph-13 text-text-soft-500 md:hidden">{active.hint}</p>
    </div>
  );
}

type StageTab = 'mesh' | 'steer' | 'worktree' | 'handoff';

export const stageTabs: {
  id: StageTab;
  label: string;
  summary: string;
  transport: string;
  latency: string;
  command: string;
  lines: { tone?: 'muted' | 'ok' | 'accent' | 'warn' | 'plain'; text: string }[];
  metrics: { label: string; value: string; suffix?: string }[];
}[] = [
  {
    id: 'mesh',
    label: 'Discover',
    summary:
      'Every Claude Code, Codex, Antigravity, OpenCode and Gemini session on the machine, in one read-only index.',
    transport: 'lap MCP · SQLite WAL + FTS5',
    latency: '18.4 ms',
    command: 'mcp: lap/agents_list { includeArchived: true, since: "7d", limit: 4 }',
    lines: [
      { tone: 'muted', text: '# Sessions (showing 4 of 38 in last 7d · token-efficient Markdown)' },
      { tone: 'ok', text: '- lap://claude-code/7f91c2a8  [attached · running]  "Fix OAuth refresh race"  ~/code/web' },
      { tone: 'ok', text: '- lap://codex/01a24571-7170   [attached · idle]     "Add worktree gate tests" ~/code/api' },
      { tone: 'plain', text: '- lap://antigravity/1ce8f80f  [attached · running]  "Redesign MCP server"     ~/code/lap' },
      { tone: 'plain', text: '- lap://opencode/ses_019c8e   [observed · stopped]  "Terraform IAM audit"     ~/code/infra' },
      { tone: 'muted', text: 'Next page: cursor="4" · Read summary or screenshots: lap/session_read' },
    ],
    metrics: [
      { label: 'Sessions discovered', value: '22,019' },
      { label: 'MCP list latency', value: '18.4', suffix: 'ms' },
      { label: 'Idle daemons', value: '0' },
    ],
  },
  {
    id: 'steer',
    label: 'Steer',
    summary:
      'Nudge a live session over its private socket. A turn ID guard rejects messages that arrive too late.',
    transport: '0600 .sock · Peer UDS JSON-RPC',
    latency: '13.8 ms',
    command: 'agents steer lap://codex/sess-db05 "Keep backward-compatible API" --turn turn-2d27 --json',
    lines: [
      { tone: 'muted', text: '# Dialing $TMPDIR/lap-501/sess-db05.sock (mode 0600)' },
      { tone: 'plain', text: '{' },
      { tone: 'plain', text: '  "turnId": "turn-2d27",' },
      { tone: 'ok', text: '  "deliveryStatus": "accepted_in_turn",' },
      { tone: 'accent', text: '  "effectiveStrategy": "in_turn",' },
      { tone: 'plain', text: '  "messageId": "msg-91b4f0"' },
      { tone: 'plain', text: '}' },
      { tone: 'warn', text: '# If turn-2d27 already ended -> returns "rejected_turn_ended" (never corrupts next turn)' },
    ],
    metrics: [
      { label: 'Socket mode', value: '0600' },
      { label: 'Steer RTT', value: '13.8', suffix: 'ms' },
      { label: 'Concurrency guard', value: 'turnId' },
    ],
  },
  {
    id: 'worktree',
    label: 'Spawn',
    summary:
      'Run a subagent on its own lap/* branch and verify the result with a test gate before you look at it.',
    transport: 'lap/* worktree · deterministic gate',
    latency: 'go test PASS',
    command: 'agents spawn --driver codex --worktree --gate "go test ./..." --prompt "Fix Add() in calc.go" --json',
    lines: [
      { tone: 'plain', text: '{' },
      { tone: 'plain', text: '  "sessionUri": "lap://codex/sess-d69bbc1f",' },
      { tone: 'ok', text: '  "worktreeArtifact": {' },
      { tone: 'accent', text: '    "branch": "lap/codex-1796490281",' },
      { tone: 'plain', text: '    "changedFiles": ["calc.go"],' },
      { tone: 'ok', text: '    "diffStat": "calc.go | 2 +- (1 insertion, 1 deletion)"' },
      { tone: 'ok', text: '  }' },
      { tone: 'plain', text: '}' },
    ],
    metrics: [
      { label: 'Main branch', value: 'Untouched' },
      { label: 'Clean worktrees', value: 'Auto-pruned' },
      { label: 'Dirty worktrees', value: 'Preserved' },
    ],
  },
  {
    id: 'handoff',
    label: 'Hand off',
    summary:
      'Move a task to another tool with its branch, touched files, diff stats and a token-budgeted summary.',
    transport: 'FTS5 BM25 + raw_ref byte slices',
    latency: '154 ms',
    command: 'agents handoff lap://claude-code/7f91c2a8 --to codex --budget 2000 --json',
    lines: [
      { tone: 'plain', text: '{' },
      { tone: 'plain', text: '  "sourceUri": "lap://claude-code/7f91c2a8",' },
      { tone: 'accent', text: '  "targetDriver": "codex",' },
      { tone: 'plain', text: '  "gitBranch": "feat/auth-refresh",' },
      { tone: 'plain', text: '  "touchedFiles": ["internal/auth/token.go", "internal/auth/token_test.go"],' },
      { tone: 'ok', text: '  "diffStat": "2 files changed, 48 insertions(+), 11 deletions(-)",' },
      { tone: 'muted', text: '  "markdownPrompt": "## Handoff Context (1,420 tokens) ..."' },
      { tone: 'plain', text: '}' },
    ],
    metrics: [
      { label: 'Inspect views', value: '3', suffix: 'tiers' },
      { label: 'FTS5 search', value: '17.8', suffix: 'ms' },
      { label: 'Vendor lock-in', value: 'None' },
    ],
  },
];

// The terminal is monochrome like the rest of the site: emphasis is ink weight, not hue.
const toneClass: Record<string, string> = {
  ok: 'font-medium text-text-strong-950',
  accent: 'font-medium text-text-strong-950',
  warn: 'text-text-soft-500',
  muted: 'text-text-soft-500',
  plain: 'text-text-sub-600',
};

/** One frame of the stage: a terminal window showing real `agents` output. */
export function TerminalFrame({ index, animate }: { index: number; animate: boolean }) {
  const active = stageTabs[index] ?? stageTabs[0];

  return (
    <WindowShell title="agents" detail={` — ${active.transport}`}>
      <div className="overflow-x-auto px-4 py-4 text-left font-mono text-[12px] leading-[21px] sm:px-6 sm:py-6 sm:text-[12.5px] sm:leading-[22px] lg:h-[300px]">
        <motion.div
          key={active.id}
          initial={animate ? { opacity: 0, y: 6 } : false}
          animate={{ opacity: 1, y: 0 }}
          transition={uiMotionSpring.quick}
        >
          <div className="mb-3 flex items-start gap-2.5 whitespace-pre">
            <span className="select-none text-text-soft-400">$</span>
            <span className="font-medium text-text-strong-950">{active.command}</span>
          </div>
          <div>
            {active.lines.map((line) => (
              <div key={line.text} className={`whitespace-pre ${toneClass[line.tone ?? 'plain']}`}>
                {line.text}
              </div>
            ))}
          </div>
        </motion.div>
      </div>

      <dl className="grid grid-cols-3 border-t-[0.5px] border-stroke-soft-200">
        {active.metrics.map((m) => (
          <div key={m.label} className="px-4 py-3 text-left sm:px-6 sm:py-4">
            <dt className="text-paragraph-xs text-text-soft-500 sm:text-paragraph-13">{m.label}</dt>
            <dd className="mt-1 text-label-sm tabular-nums text-text-strong-950 sm:text-label-md">
              {m.value}
              {m.suffix ? (
                <span className="ml-1 text-paragraph-13 text-text-soft-500">{m.suffix}</span>
              ) : null}
            </dd>
          </div>
        ))}
      </dl>
    </WindowShell>
  );
}
