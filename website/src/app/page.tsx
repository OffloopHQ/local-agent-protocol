import Link from 'next/link';
import { LapLogo, SiteHeader } from '@/components/brand';
import { InstallCommandBar, TerminalStage } from '@/components/terminal-stage';

const agentsList = [
  {
    name: 'OpenAI Codex',
    detail: 'CLI · ChatGPT & Codex Desktop · Cloud',
    badge: 'Read-only SQLite + JSONL',
  },
  {
    name: 'Claude Code',
    detail: 'CLI · Desktop Code Tab · Cowork',
    badge: 'Native CLI + Hooks',
  },
  {
    name: 'OpenCode',
    detail: 'v2 SQLite · Legacy JSON sessions',
    badge: 'opencode.db',
  },
  {
    name: 'Gemini CLI',
    detail: 'Local chat history · Headless runs',
    badge: '~/.gemini',
  },
  {
    name: 'Terminal Multiplexers',
    detail: 'Rex · cmux · tmux',
    badge: 'Status badges',
  },
];

const usageModes = [
  {
    mode: 'Terminal CLI',
    command: 'agents ls · search · handoff',
    detail: 'Use directly from any shell to find past sessions, inspect transcripts, or spawn parallel bugfixes.',
    highlight: false,
  },
  {
    mode: 'Inside Claude & Codex',
    command: 'npx skills add OffloopHQ/local-agent-protocol',
    detail: 'Ask your active agent in plain English to search your Codex history, hand off a thread, or fan out work.',
    highlight: true,
  },
  {
    mode: 'Workflows & SDKs',
    command: 'agents workflow fanout · lap_workflow.py',
    detail: 'Run CSV batch audits, YAML pipelines, or Python scripts with isolated Git worktrees and test gates.',
    highlight: false,
  },
];

export default function HomePage() {
  return (
    <div className="flex min-h-screen flex-col">
      <SiteHeader />

      <main className="flex-1">
        {/* Hero */}
        <section className="bg-mist px-4 pb-16 pt-16 sm:px-6 sm:pt-24 md:pb-24">
          <div className="mx-auto flex max-w-[1120px] flex-col items-center text-center">
            <Link
              href="/docs/installation"
              className="inline-flex items-center gap-2 rounded-full bg-[#f4f5f2] px-3.5 py-1.5 text-[12.5px] font-medium text-[#525866] transition-colors hover:bg-[#eceee9] dark:bg-[#151816] dark:text-[#99a0ae] dark:hover:bg-[#1c201d]"
            >
              <span className="h-2 w-2 rounded-full bg-[#26be6d]" />
              <span className="text-[#0e121b] dark:text-[#f8fafc]">v0.1.0-beta.1</span>
              <span>·</span>
              <span>Single Binary · Zero Background Daemon</span>
            </Link>

            <h1 className="mt-6 max-w-[880px] text-[40px] font-medium leading-[1.06] tracking-[-0.035em] text-[#0e121b] sm:text-[56px] md:text-[64px] dark:text-[#f8fafc]">
              Coordinate every local{' '}
              <span className="text-[#525866] dark:text-[#99a0ae]">
                coding agent.
              </span>
            </h1>

            <p className="mt-5 max-w-[700px] text-[17px] leading-[26px] tracking-[-0.01em] text-[#525866] sm:text-[20px] sm:leading-[30px] dark:text-[#99a0ae]">
              <span className="font-medium text-[#0e121b] dark:text-[#f8fafc]">
                One CLI for all your coding tools.
              </span>{' '}
              Search every Claude Code, Codex, OpenCode, and Gemini session on your machine, hand off context in one command, and run parallel agents in isolated Git worktrees.
            </p>

            <div className="mt-8 flex w-full flex-col items-center justify-center gap-3 sm:w-auto sm:flex-row">
              <Link
                href="/docs/quickstart"
                className="inline-flex h-12 w-full max-w-[260px] items-center justify-center gap-2 rounded-full bg-[#26be6d] px-6 text-[15px] font-medium text-white transition-all hover:bg-[#22b063] active:scale-[0.98] sm:w-auto"
              >
                2-Minute Quickstart
                <span aria-hidden="true">→</span>
              </Link>
              <Link
                href="/docs/cli"
                className="inline-flex h-12 w-full max-w-[260px] items-center justify-center rounded-full bg-[#eceee9] px-6 text-[15px] font-medium text-[#0e121b] transition-all hover:bg-[#e2e5df] active:scale-[0.98] sm:w-auto dark:bg-[#1c201d] dark:text-[#f8fafc] dark:hover:bg-[#252a26]"
              >
                Explore CLI Reference
              </Link>
            </div>

            <InstallCommandBar />
          </div>

          <div className="mx-auto mt-12 max-w-[1160px] sm:mt-16">
            <TerminalStage />
          </div>
        </section>

        {/* Supported Agents Strip */}
        <section className="px-4 py-8 sm:px-6">
          <div className="mx-auto max-w-[1160px]">
            <div className="mb-4 text-center text-[11px] font-medium uppercase tracking-[0.08em] text-[#656b78] dark:text-[#99a0ae]">
              Reads your existing CLI &amp; Desktop sessions read-only — never touches your credentials or keys
            </div>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-5">
              {agentsList.map((a) => (
                <div
                  key={a.name}
                  className="flex flex-col justify-between rounded-[20px] bg-[#f4f5f2] p-4 dark:bg-[#151816]"
                >
                  <div>
                    <div className="text-[14.5px] font-medium text-[#0e121b] dark:text-[#f8fafc]">
                      {a.name}
                    </div>
                    <div className="mt-1 text-[12.5px] leading-[18px] text-[#525866] dark:text-[#99a0ae]">
                      {a.detail}
                    </div>
                  </div>
                  <div className="mt-3">
                    <span className="inline-block rounded-full bg-white px-2.5 py-0.5 font-mono text-[11px] text-[#157e46] shadow-raised dark:bg-[#1f2420] dark:text-[#5fe79c]">
                      {a.badge}
                    </span>
                  </div>
                </div>
              ))}
            </div>
          </div>
        </section>

        {/* Bento Feature Grid */}
        <section className="px-4 py-14 sm:px-6 md:py-20">
          <div className="mx-auto max-w-[1160px]">
            <div className="max-w-[680px]">
              <div className="text-[11px] font-medium uppercase tracking-[0.08em] text-[#157e46] dark:text-[#5fe79c]">
                Why developers use agents
              </div>
              <h2 className="mt-2 text-[32px] font-medium leading-[1.1] tracking-[-0.03em] text-[#0e121b] sm:text-[44px] dark:text-[#f8fafc]">
                Zero background daemon.{' '}
                <span className="text-[#525866] dark:text-[#99a0ae]">
                  Built for real local workflows.
                </span>
              </h2>
            </div>

            <div className="mt-10 grid grid-cols-1 gap-4 lg:grid-cols-12">
              {/* Tile 1: Local Socket + SQLite */}
              <div className="flex flex-col justify-between rounded-[28px] bg-[#f4f5f2] p-6 sm:p-8 lg:col-span-7 dark:bg-[#151816]">
                <div>
                  <span className="text-[11px] font-medium uppercase tracking-[0.08em] text-[#525866] dark:text-[#99a0ae]">
                    Lightweight by design
                  </span>
                  <h3 className="mt-2 text-[24px] font-medium leading-[30px] tracking-[-0.02em] text-[#0e121b] dark:text-[#f8fafc]">
                    Per-session <code className="font-mono text-[#157e46] dark:text-[#5fe79c]">.sock</code> for live control. One SQLite file for history.
                  </h3>
                  <p className="mt-2.5 text-[15px] leading-[24px] text-[#525866] dark:text-[#99a0ae]">
                    Nothing runs in the background when you are idle. Managed background runs create a private{' '}
                    <code className="font-mono text-[13px]">0600</code> Unix socket that vanishes on exit, while{' '}
                    <code className="font-mono text-[13px]">~/.agents/lap/state.db</code> indexes your sessions for instant full-text search.
                  </p>
                </div>

                <div className="mt-6 grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="rounded-[20px] bg-white p-5 shadow-raised dark:bg-[#1f2420]">
                    <div className="flex items-center gap-2 text-[12px] font-medium text-[#157e46] dark:text-[#5fe79c]">
                      <span className="h-2 w-2 rounded-full bg-[#26be6d]" />
                      Live Session Socket
                    </div>
                    <div className="mt-2 font-mono text-[13.5px] font-medium text-[#0e121b] dark:text-[#f8fafc]">
                      $TMPDIR/lap-&lt;uid&gt;/*.sock
                    </div>
                    <p className="mt-1.5 text-[13px] leading-[19px] text-[#525866] dark:text-[#99a0ae]">
                      Steer active turns with <code className="font-mono">--turn</code> guards, interrupt, or stop cleanly.
                    </p>
                  </div>
                  <div className="rounded-[20px] bg-white p-5 shadow-raised dark:bg-[#1f2420]">
                    <div className="flex items-center gap-2 text-[12px] font-medium text-[#525866] dark:text-[#99a0ae]">
                      <span className="h-2 w-2 rounded-full bg-[#0e121b] dark:bg-[#f8fafc]" />
                      Local Search Index
                    </div>
                    <div className="mt-2 font-mono text-[13.5px] font-medium text-[#0e121b] dark:text-[#f8fafc]">
                      ~/.agents/lap/state.db
                    </div>
                    <p className="mt-1.5 text-[13px] leading-[19px] text-[#525866] dark:text-[#99a0ae]">
                      Incremental SQLite WAL + FTS5 search across CLI and Desktop histories.
                    </p>
                  </div>
                </div>
              </div>

              {/* Tile 2: Real Workstation Speed */}
              <div className="flex flex-col justify-between rounded-[28px] bg-[#0f1a14] p-6 text-white sm:p-8 lg:col-span-5">
                <div>
                  <span className="text-[11px] font-medium uppercase tracking-[0.08em] text-[#5fe79c]">
                    Tested on Real History
                  </span>
                  <div className="mt-4 flex items-baseline gap-2">
                    <span className="font-sans text-[52px] font-medium leading-[56px] tracking-[-0.03em] tabular-nums text-white sm:text-[58px]">
                      22,019
                    </span>
                    <span className="text-[18px] font-medium text-white/50">
                      sessions
                    </span>
                  </div>
                  <p className="mt-3 text-[14.5px] leading-[22px] text-white/70">
                    Discovered in <span className="font-mono text-white">9.4 s</span> cold across Codex Desktop, Claude Code, Claude Desktop, Cowork, and OpenCode — with instant incremental updates afterwards.
                  </p>
                </div>

                <div className="mt-6 grid grid-cols-2 gap-3 border-t border-white/10 pt-5">
                  <div>
                    <div className="font-mono text-[22px] font-medium tabular-nums text-[#5fe79c]">
                      17.8<span className="ml-0.5 text-[13px] text-white/50">ms</span>
                    </div>
                    <div className="text-[12px] text-white/55">Full-text search</div>
                  </div>
                  <div>
                    <div className="font-mono text-[22px] font-medium tabular-nums text-[#5fe79c]">
                      127<span className="ml-0.5 text-[13px] text-white/50">ms</span>
                    </div>
                    <div className="text-[12px] text-white/55">On-demand inspect</div>
                  </div>
                </div>
              </div>

              {/* Tile 3: Worktrees & Gates */}
              <div className="flex flex-col justify-between rounded-[28px] bg-[#f4f5f2] p-6 sm:p-8 lg:col-span-5 dark:bg-[#151816]">
                <div>
                  <span className="text-[11px] font-medium uppercase tracking-[0.08em] text-[#525866] dark:text-[#99a0ae]">
                    Safe Parallelism
                  </span>
                  <h3 className="mt-2 text-[24px] font-medium leading-[30px] tracking-[-0.02em] text-[#0e121b] dark:text-[#f8fafc]">
                    Isolated Git worktrees with automatic test gates.
                  </h3>
                  <p className="mt-2.5 text-[15px] leading-[24px] text-[#525866] dark:text-[#99a0ae]">
                    Run multiple agents on the same repository without merge collisions. Clean worktrees auto-remove on stop; modified branches are preserved for review.
                  </p>
                </div>

                <div className="mt-6 space-y-2.5">
                  <div className="flex items-center justify-between rounded-[16px] bg-white px-4 py-3 text-[13px] shadow-raised dark:bg-[#1f2420]">
                    <span className="font-mono text-[#0e121b] dark:text-[#f8fafc]">--worktree</span>
                    <span className="text-[#157e46] dark:text-[#5fe79c]">Clean pruned · Dirty kept</span>
                  </div>
                  <div className="flex items-center justify-between rounded-[16px] bg-white px-4 py-3 text-[13px] shadow-raised dark:bg-[#1f2420]">
                    <span className="font-mono text-[#0e121b] dark:text-[#f8fafc]">--gate &quot;go test ./...&quot;</span>
                    <span className="text-[#525866] dark:text-[#99a0ae]">Auto-repairs failures</span>
                  </div>
                  <div className="flex items-center justify-between rounded-[16px] bg-white px-4 py-3 text-[13px] shadow-raised dark:bg-[#1f2420]">
                    <span className="font-mono text-[#0e121b] dark:text-[#f8fafc]">--output-schema</span>
                    <span className="text-[#525866] dark:text-[#99a0ae]">Validated JSON output</span>
                  </div>
                </div>
              </div>

              {/* Tile 4: Three Ways to Use */}
              <div className="flex flex-col justify-between rounded-[28px] bg-[#f4f5f2] p-6 sm:p-8 lg:col-span-7 dark:bg-[#151816]">
                <div>
                  <span className="text-[11px] font-medium uppercase tracking-[0.08em] text-[#525866] dark:text-[#99a0ae]">
                    Fits Your Workflow
                  </span>
                  <h3 className="mt-2 text-[24px] font-medium leading-[30px] tracking-[-0.02em] text-[#0e121b] dark:text-[#f8fafc]">
                    Use from your terminal — or let Claude and Codex drive it.
                  </h3>
                </div>

                <div className="mt-5 overflow-hidden rounded-[20px] bg-white shadow-raised dark:bg-[#1f2420]">
                  <div className="divide-y divide-[#0e121b]/[0.06] dark:divide-white/[0.06]">
                    {usageModes.map((row) => (
                      <div
                        key={row.mode}
                        className={`grid grid-cols-1 gap-1.5 px-5 py-4 sm:grid-cols-12 sm:items-center sm:gap-3 ${
                          row.highlight ? 'bg-[#e6f6ec]/60 dark:bg-[#26be6d]/10' : ''
                        }`}
                      >
                        <div className="flex items-center gap-2 sm:col-span-3">
                          {row.highlight ? (
                            <span className="h-2 w-2 shrink-0 rounded-full bg-[#26be6d]" />
                          ) : null}
                          <span
                            className={`text-[13.5px] font-semibold ${
                              row.highlight
                                ? 'text-[#157e46] dark:text-[#5fe79c]'
                                : 'text-[#0e121b] dark:text-[#f8fafc]'
                            }`}
                          >
                            {row.mode}
                          </span>
                        </div>
                        <div className="font-mono text-[12px] text-[#656b78] sm:col-span-4 dark:text-[#99a0ae]">
                          {row.command}
                        </div>
                        <div className="text-[13px] leading-[19px] text-[#525866] sm:col-span-5 dark:text-[#cbd5e1]">
                          {row.detail}
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        {/* Closing CTA */}
        <section className="px-4 pb-20 pt-4 sm:px-6">
          <div className="mx-auto max-w-[1160px]">
            <div className="flex flex-col items-start justify-between gap-6 rounded-[32px] bg-[#0f1a14] p-8 text-white sm:p-12 md:flex-row md:items-center">
              <div className="max-w-[580px]">
                <h2 className="text-[28px] font-medium leading-[1.15] tracking-[-0.03em] sm:text-[36px]">
                  One binary. Zero daemon.{' '}
                  <span className="text-white/60">Every local agent in sync.</span>
                </h2>
                <p className="mt-3 text-[15px] leading-[24px] text-white/70">
                  Install in ten seconds, run <code className="font-mono text-white">agents ls --all</code>, and see every coding session on your machine immediately.
                </p>
              </div>
              <div className="flex flex-wrap gap-3">
                <Link
                  href="/docs/quickstart"
                  className="inline-flex h-12 items-center rounded-full bg-[#26be6d] px-6 text-[15px] font-medium text-white transition-all hover:bg-[#22b063]"
                >
                  Start in 2 Minutes
                </Link>
                <Link
                  href="/docs/integrations"
                  className="inline-flex h-12 items-center rounded-full bg-white/10 px-6 text-[15px] font-medium text-white transition-all hover:bg-white/16"
                >
                  Connect Claude &amp; Codex
                </Link>
              </div>
            </div>
          </div>
        </section>
      </main>

      <footer className="px-4 py-8 sm:px-6">
        <div className="mx-auto flex max-w-[1160px] flex-col items-center justify-between gap-4 border-t border-[#0e121b]/[0.07] pt-8 text-[13px] text-[#656b78] sm:flex-row dark:border-white/[0.08] dark:text-[#99a0ae]">
          <LapLogo compact />
          <div className="flex flex-wrap items-center gap-5">
            <Link href="/docs/quickstart" className="hover:text-[#0e121b] dark:hover:text-white">
              Quickstart
            </Link>
            <Link href="/docs/sessions-and-search" className="hover:text-[#0e121b] dark:hover:text-white">
              Sessions
            </Link>
            <Link href="/docs/subagents-and-worktrees" className="hover:text-[#0e121b] dark:hover:text-white">
              Worktrees
            </Link>
            <Link href="/docs/cli" className="hover:text-[#0e121b] dark:hover:text-white">
              CLI Reference
            </Link>
            <a
              href="https://github.com/OffloopHQ/local-agent-protocol"
              target="_blank"
              rel="noreferrer"
              className="hover:text-[#0e121b] dark:hover:text-white"
            >
              GitHub
            </a>
          </div>
          <span>Apache-2.0 · OffloopHQ</span>
        </div>
      </footer>
    </div>
  );
}
