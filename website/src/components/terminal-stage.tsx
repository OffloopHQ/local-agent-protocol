'use client';

import { useState } from 'react';

type InstallTab = 'install' | 'skill' | 'setup';

const installOptions: Record<
  InstallTab,
  { label: string; command: string; hint: string }
> = {
  install: {
    label: 'One-line Install',
    command:
      'curl -fsSL https://raw.githubusercontent.com/OffloopHQ/local-agent-protocol/main/scripts/install.sh | sh',
    hint: 'SHA-256 verified · atomic install to ~/.local/bin/agents · macOS & Linux',
  },
  skill: {
    label: 'Agent Skill',
    command: 'npx skills add OffloopHQ/local-agent-protocol',
    hint: 'Zero-bloat progressive Skill stub for Claude Code, Codex, OpenCode & Antigravity',
  },
  setup: {
    label: 'Connect Agents',
    command: 'agents setup --all',
    hint: 'Installs the `agents` skill and tool bridge into Claude Code and Codex',
  },
};

export function InstallCommandBar() {
  const [tab, setTab] = useState<InstallTab>('install');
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
    <div className="mx-auto mt-8 w-full max-w-[880px]">
      <div className="mb-2.5 flex items-center justify-center gap-1">
        <div className="inline-flex rounded-full bg-[#eceee9] p-1 dark:bg-[#1c201d]">
          {(Object.keys(installOptions) as InstallTab[]).map((key) => {
            const isSelected = tab === key;
            return (
              <button
                key={key}
                type="button"
                aria-pressed={isSelected}
                onClick={() => {
                  setTab(key);
                  setCopied(false);
                }}
                className={`cursor-pointer rounded-full px-3.5 py-1 text-[12.5px] font-medium transition-all ${
                  isSelected
                    ? 'bg-white text-[#0e121b] shadow-raised dark:bg-[#0e121b] dark:text-[#f8fafc]'
                    : 'text-[#525866] hover:text-[#0e121b] dark:text-[#99a0ae] dark:hover:text-white'
                }`}
              >
                {installOptions[key].label}
              </button>
            );
          })}
        </div>
      </div>

      <div className="flex items-center justify-between gap-3 rounded-full bg-[#0e121b] py-2.5 pl-5 pr-2.5 text-left text-white shadow-terminal">
        <div className="flex min-w-0 items-center gap-2.5 overflow-x-auto">
          <span className="select-none font-mono text-[12.5px] text-[#26be6d]">$</span>
          <code className="whitespace-nowrap font-mono text-[12px] text-[#e6edf3] sm:text-[12.5px]">
            {active.command}
          </code>
        </div>
        <button
          type="button"
          onClick={handleCopy}
          className="shrink-0 cursor-pointer rounded-full bg-white/10 px-3.5 py-1.5 text-[12px] font-medium text-white transition-colors hover:bg-white/18"
        >
          {copied ? (
            <span className="text-[#26be6d]">Copied ✓</span>
          ) : (
            'Copy'
          )}
        </button>
      </div>
      <p className="mt-2.5 text-center text-[12.5px] text-[#656b78] dark:text-[#99a0ae]">
        {active.hint}
      </p>
    </div>
  );
}

type StageTab = 'mesh' | 'steer' | 'worktree' | 'handoff';

const stageTabs: {
  id: StageTab;
  label: string;
  transport: string;
  latency: string;
  command: string;
  lines: { tone?: 'muted' | 'ok' | 'accent' | 'warn' | 'plain'; text: string }[];
  metrics: { label: string; value: string; suffix?: string }[];
}[] = [
  {
    id: 'mesh',
    label: 'Session Mesh',
    transport: 'state.db · SQLite WAL + FTS5',
    latency: '41.4 ms',
    command: 'agents ls --all --limit 4',
    lines: [
      { tone: 'muted', text: 'SESSION URI                         OWNERSHIP   STATUS    CWD' },
      { tone: 'ok', text: 'lap://claude-code/7f91c2a8          attached    idle      ~/FrontendProjects/polyx' },
      { tone: 'ok', text: 'lap://codex/01a24571-7170-7162      attached    idle      ~/FunProjects/local-agent-protocol' },
      { tone: 'plain', text: 'lap://opencode/ses_019c8e12         observed    stopped   ~/FunProjects/cymule' },
      { tone: 'plain', text: 'lap://claude-cowork/local_8c92aa    observed    stopped   ~/Documents/specs' },
      { tone: 'muted', text: 'Showing 4 of 3,514 top-level sessions (22,019 with --include-subagents)' },
    ],
    metrics: [
      { label: 'Sessions discovered', value: '22,019' },
      { label: 'Active ls latency', value: '41.4', suffix: 'ms' },
      { label: 'Idle daemons', value: '0' },
    ],
  },
  {
    id: 'steer',
    label: 'Mid-Turn Steer',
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
    label: 'Worktree + Gate',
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
    label: 'Cross-Harness Handoff',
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

export function TerminalStage() {
  const [activeId, setActiveId] = useState<StageTab>('mesh');
  const active = stageTabs.find((t) => t.id === activeId) ?? stageTabs[0];

  return (
    <div className="rounded-[32px] bg-[#f4f5f2] p-3 sm:p-5 dark:bg-[#151816]">
      {/* Segmented pill tabs */}
      <div className="mb-3 flex flex-wrap items-center justify-between gap-2 px-1">
        <div className="inline-flex flex-wrap gap-1 rounded-full bg-[#eceee9] p-1 dark:bg-[#1c201d]">
          {stageTabs.map((t) => {
            const isSelected = t.id === activeId;
            return (
              <button
                key={t.id}
                type="button"
                onClick={() => setActiveId(t.id)}
                className={`rounded-full px-3.5 py-1.5 text-[13px] font-medium transition-all ${
                  isSelected
                    ? 'bg-white text-[#0e121b] shadow-raised dark:bg-[#0e121b] dark:text-[#f8fafc]'
                    : 'text-[#525866] hover:text-[#0e121b] dark:text-[#99a0ae] dark:hover:text-white'
                }`}
              >
                {t.label}
              </button>
            );
          })}
        </div>

        <div className="hidden items-center gap-2 rounded-full bg-white px-3.5 py-1.5 text-[12px] font-medium text-[#525866] shadow-raised sm:inline-flex dark:bg-[#1f2420] dark:text-[#99a0ae]">
          <span className="h-2 w-2 rounded-full bg-[#26be6d]" />
          <span className="font-mono text-[#0e121b] dark:text-[#f8fafc]">
            {active.transport}
          </span>
          <span className="text-[#656b78]">·</span>
          <span className="font-mono tabular-nums text-[#157e46] dark:text-[#5fe79c]">
            {active.latency}
          </span>
        </div>
      </div>

      {/* Product Terminal Surface */}
      <div className="overflow-hidden rounded-[22px] bg-[#0e121b] text-white shadow-terminal">
        {/* macOS chrome bar */}
        <div className="flex items-center justify-between border-b border-white/8 px-4 py-3">
          <div className="flex items-center gap-2">
            <span className="h-2.5 w-2.5 rounded-full bg-[#ff5f56]/90" />
            <span className="h-2.5 w-2.5 rounded-full bg-[#ffbd2e]/90" />
            <span className="h-2.5 w-2.5 rounded-full bg-[#27c93f]/90" />
          </div>
          <span className="font-mono text-[12px] text-white/45">
            agents — LAP v0.1
          </span>
          <span className="inline-flex items-center gap-1.5 rounded-full bg-[#26be6d]/15 px-2.5 py-0.5 font-mono text-[11px] font-medium text-[#5fe79c]">
            <span className="h-1.5 w-1.5 rounded-full bg-[#26be6d]" />
            live
          </span>
        </div>

        {/* Terminal body */}
        <div className="overflow-x-auto px-5 py-5 text-left font-mono text-[12.5px] leading-[22px] sm:px-6 sm:text-[13px] sm:leading-[24px]">
          <div className="mb-3 flex items-start gap-2.5">
            <span className="select-none text-[#26be6d]">$</span>
            <span className="font-medium text-white">{active.command}</span>
          </div>
          <div className="space-y-0.5">
            {active.lines.map((line, i) => {
              const cls =
                line.tone === 'ok'
                  ? 'text-[#5fe79c]'
                  : line.tone === 'accent'
                    ? 'text-[#7dd3fc]'
                    : line.tone === 'warn'
                      ? 'text-[#ffa56b]'
                      : line.tone === 'muted'
                        ? 'text-white/45'
                        : 'text-white/85';
              return (
                <div key={i} className={`whitespace-pre ${cls}`}>
                  {line.text}
                </div>
              );
            })}
          </div>
        </div>

        {/* Footer telemetry strip */}
        <div className="grid grid-cols-3 divide-x divide-white/8 border-t border-white/8 bg-white/[0.025]">
          {active.metrics.map((m) => (
            <div key={m.label} className="px-4 py-3 text-left sm:px-6">
              <div className="text-[11px] font-medium uppercase tracking-[0.06em] text-white/45">
                {m.label}
              </div>
              <div className="mt-0.5 font-mono text-[16px] font-medium tabular-nums text-white sm:text-[18px]">
                {m.value}
                {m.suffix ? (
                  <span className="ml-1 text-[13px] text-white/45">{m.suffix}</span>
                ) : null}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
