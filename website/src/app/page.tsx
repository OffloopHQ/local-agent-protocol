import type { ReactNode } from 'react';
import { Hero } from '@/components/hero';
import { LiftLink, RollLink, SiteFooter, SiteHeader, SitePill } from '@/components/site-chrome';
import { InstallCommandBar } from '@/components/terminal-stage';
import { cn } from '@/offloop/cn';
import {
  DISPLAY_CARD_TITLE_CLASS,
  DISPLAY_HEADING_CLASS,
  PAGE_INSET_X_CLASS,
  SCENE_COPY_DESCRIPTION_CLASS,
  SCENE_COPY_TITLE_CLASS,
} from '@/offloop/site-tokens';
import { Reveal } from '@/offloop/site-ui';

const harnesses = [
  {
    name: 'OpenAI Codex',
    detail: 'CLI · ChatGPT & Codex Desktop · Cloud',
    integration: 'SQLite + JSONL',
  },
  {
    name: 'Claude Code',
    detail: 'CLI · Desktop Code Tab · Cowork',
    integration: 'Native CLI + Hooks',
  },
  {
    name: 'Google Antigravity',
    detail: 'App 2.0 · IDE · agy CLI',
    integration: 'SQLite + --json-schema',
  },
  {
    name: 'OpenCode',
    detail: 'v2 SQLite · Legacy JSON sessions',
    integration: 'opencode.db',
  },
  {
    name: 'Gemini CLI',
    detail: 'Local chat history · Headless runs',
    integration: '~/.gemini',
  },
];

const stats = [
  { value: '22,019', unit: '', label: 'Sessions discovered on one real workstation' },
  { value: '110', unit: 'ms', label: 'Cold first query, full index in background' },
  { value: '17.8', unit: 'ms', label: 'Full-text search' },
  { value: '127', unit: 'ms', label: 'On-demand inspect' },
];

const capabilities = [
  {
    title: 'Isolated worktrees',
    body: 'Run several agents on one repository without collisions. Clean worktrees are pruned on stop; modified branches are kept for review.',
    code: 'agents spawn --worktree',
    href: '/docs/subagents-and-worktrees',
  },
  {
    title: 'Deterministic gates',
    body: 'Verify every run with a shell command. If the gate fails, stderr goes back to the agent for a bounded repair attempt.',
    code: '--gate "go test ./..."',
    href: '/docs/subagents-and-worktrees',
  },
  {
    title: 'Mid-turn steering',
    body: 'Message a running turn over its own 0600 Unix socket. An expected turn ID rejects anything that arrives after the turn ended.',
    code: 'agents steer --turn <id>',
    href: '/docs/steering-and-handoff',
  },
  {
    title: 'Cross-agent handoff',
    body: 'Carry a task from Claude Code to Codex or Antigravity with its branch, touched files, diff stats, and a token-budgeted summary.',
    code: 'agents handoff --to codex',
    href: '/docs/handoffs',
  },
  {
    title: 'Native MCP server',
    body: 'Connect Claude Code, Codex, and Antigravity to one local MCP server with token-efficient Markdown outputs, ReadOnlyHint safety, and multimodal screenshot reads.',
    code: 'agents setup --all',
    href: '/docs/mcp',
  },
  {
    title: 'Workflows and SDKs',
    body: 'Fan out over CSV targets, describe YAML pipelines, or script agents with the zero-dependency Python and TypeScript SDKs.',
    code: 'agents workflow fanout',
    href: '/docs/workflows',
  },
];

const usageModes = [
  {
    mode: 'MCP Server (Recommended)',
    command: 'agents setup --all  # Claude · Codex · Antigravity',
    detail: 'Ask your active agent in plain English to search history, inspect screenshots, hand off threads, or spawn isolated worktree fixes via native MCP tools.',
    href: '/docs/mcp',
    cta: 'MCP tools reference',
  },
  {
    mode: 'Workflows & SDKs',
    command: 'agents workflow fanout · lap_workflow.py',
    detail: 'Run CSV batch audits, YAML pipelines, or zero-dependency Python and TypeScript scripts with isolated Git worktrees and test gates.',
    href: '/docs/workflows',
    cta: 'Workflows',
  },
  {
    mode: 'Terminal CLI',
    command: 'agents ls --all --since 7d · search · handoff',
    detail: 'Use directly from any shell or CI script when you want fast terminal tables, JSON output, or shell pipelines.',
    href: '/docs/cli',
    cta: 'CLI reference',
  },
];

const container = cn('mx-auto w-full max-w-[1280px]', PAGE_INSET_X_CLASS);
const section = cn(container, 'py-16 sm:py-24 lg:py-32');

/** Section copy in the hero's own shape: display title left, supporting line on its last line, right. */
function SectionCopy({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <Reveal className="grid grid-cols-1 items-end gap-x-12 lg:grid-cols-[minmax(0,1fr)_365px]">
      <h2 className={cn(SCENE_COPY_TITLE_CLASS, 'max-w-[640px] text-balance')}>{title}</h2>
      {children ? <p className={cn(SCENE_COPY_DESCRIPTION_CLASS, 'lg:pb-2')}>{children}</p> : null}
    </Reveal>
  );
}

function InlineCode({ children }: { children: ReactNode }) {
  return (
    <code className="whitespace-nowrap rounded-4 bg-bg-weak-50 px-1.5 py-0.5 font-mono text-[0.88em] text-text-strong-950">
      {children}
    </code>
  );
}

export default function HomePage() {
  return (
    <div className="flex min-h-screen flex-col bg-bg-page text-text-strong-950">
      <SiteHeader />

      <main className="flex-1">
        <Hero />

        {/* Install */}
        <section className={section}>
          <SectionCopy title="Install in one line.">
            A single binary for macOS and Linux. Then connect the agents you already use.
          </SectionCopy>
          <Reveal className="mt-10 sm:mt-14" delay={0.06}>
            <InstallCommandBar />
          </Reveal>
        </section>

        {/* Harnesses: title | list, laid out horizontally first */}
        <section className={section}>
          <div className="grid grid-cols-1 gap-x-12 gap-y-10 lg:grid-cols-[424px_minmax(0,1fr)]">
            <Reveal>
              <h2 className={cn(SCENE_COPY_TITLE_CLASS, 'text-balance')}>
                Every agent on your machine.
              </h2>
              <p className={SCENE_COPY_DESCRIPTION_CLASS}>
                LAP reads your existing CLI and Desktop sessions read-only. It never touches your
                credentials or keys.
              </p>
            </Reveal>
            <Reveal delay={0.06}>
              <ul className="border-t border-text-strong-950/10">
                {harnesses.map((h) => (
                  <li
                    key={h.name}
                    className="grid grid-cols-1 gap-x-6 gap-y-1 border-b border-text-strong-950/10 py-5 sm:grid-cols-[minmax(0,1.1fr)_minmax(0,1.4fr)_auto] sm:items-baseline"
                  >
                    <span className="text-label-md text-text-strong-950">{h.name}</span>
                    <span className="text-paragraph-sm text-text-soft-500">{h.detail}</span>
                    <span className="font-mono text-[12.5px] text-text-soft-500 sm:text-end">
                      {h.integration}
                    </span>
                  </li>
                ))}
              </ul>
            </Reveal>
          </div>
        </section>

        {/* Architecture */}
        <section className={section}>
          <SectionCopy title="Zero background daemon.">
            Nothing runs when you are idle. A managed run opens a private <InlineCode>0600</InlineCode>{' '}
            Unix socket that vanishes on exit, and one SQLite file indexes every session.
          </SectionCopy>

          <div className="mt-10 grid grid-cols-1 gap-3 sm:mt-14 md:grid-cols-2">
            <Reveal className="flex flex-col rounded-card bg-text-strong-950/[0.035] p-7 sm:p-10">
              <h3 className={DISPLAY_CARD_TITLE_CLASS}>A socket per live session.</h3>
              <p className="mt-4 max-w-[420px] text-paragraph-sm text-text-soft-500">
                Steer active turns with <InlineCode>--turn</InlineCode> guards, interrupt, or stop
                cleanly.
              </p>
              <code className="mt-10 break-all font-mono text-[12.5px] text-text-strong-950 md:mt-auto md:pt-16">
                $TMPDIR/lap-&lt;uid&gt;/*.sock
              </code>
            </Reveal>
            <Reveal
              className="flex flex-col rounded-card bg-text-strong-950/[0.035] p-7 sm:p-10"
              delay={0.06}
            >
              <h3 className={DISPLAY_CARD_TITLE_CLASS}>One file for all history.</h3>
              <p className="mt-4 max-w-[420px] text-paragraph-sm text-text-soft-500">
                Incremental SQLite WAL + FTS5 search across CLI and Desktop histories.
              </p>
              <code className="mt-10 break-all font-mono text-[12.5px] text-text-strong-950 md:mt-auto md:pt-16">
                ~/.agents/lap/state.db
              </code>
            </Reveal>
          </div>

          <Reveal delay={0.06}>
            <dl className="mt-14 grid grid-cols-2 gap-x-8 gap-y-10 sm:mt-20 lg:grid-cols-4">
              {stats.map((s) => (
                <div key={s.label} className="border-t border-text-strong-950/10 pt-5">
                  <dd
                    className={cn(
                      DISPLAY_HEADING_CLASS,
                      'text-marketing-display-section tabular-nums max-sm:text-[44px] max-sm:leading-[1.1]'
                    )}
                  >
                    {s.value}
                    {s.unit ? (
                      <span className="ml-1.5 font-sans text-label-lg text-text-soft-500">{s.unit}</span>
                    ) : null}
                  </dd>
                  <dt className="mt-2 max-w-[220px] text-paragraph-sm text-text-soft-500">{s.label}</dt>
                </div>
              ))}
            </dl>
          </Reveal>
        </section>

        {/* Capabilities */}
        <section className={section}>
          <SectionCopy title="Parallel agents, without the collisions.">
            Every run gets its own branch, its own gate and its own socket.
          </SectionCopy>

          <div className="mt-10 grid grid-cols-1 gap-3 sm:mt-14 md:grid-cols-2 lg:grid-cols-3">
            {capabilities.map((c, i) => (
              <Reveal key={c.title} delay={(i % 3) * 0.05} className="flex">
                <LiftLink
                  href={c.href}
                  className="flex w-full flex-col rounded-card bg-text-strong-950/[0.035] p-7 transition-colors duration-200 ease-entrance hover:bg-text-strong-950/[0.05] focus-visible:bg-text-strong-950/[0.08] sm:p-8"
                >
                  <h3 className={cn(DISPLAY_CARD_TITLE_CLASS, 'max-w-[300px] text-balance')}>
                    {c.title}
                  </h3>
                  <p className="mt-4 flex-1 text-paragraph-sm text-text-soft-500">{c.body}</p>
                  <code className="mt-10 block truncate font-mono text-[12.5px] text-text-strong-950">
                    {c.code}
                  </code>
                </LiftLink>
              </Reveal>
            ))}
          </div>
        </section>

        {/* Ways to use: three columns side by side */}
        <section className={section}>
          <SectionCopy title="MCP-first inside your agent, CLI when you want it." />

          <div className="mt-10 grid grid-cols-1 gap-x-8 gap-y-10 sm:mt-14 lg:grid-cols-3">
            {usageModes.map((m, i) => (
              <Reveal
                key={m.mode}
                delay={i * 0.05}
                className="flex flex-col border-t border-text-strong-950/10 pt-6"
              >
                <h3 className="text-title-h6 text-text-strong-950">{m.mode}</h3>
                <p className="mt-2 max-w-[360px] flex-1 text-paragraph-sm text-text-soft-500">
                  {m.detail}
                </p>
                <code className="no-scrollbar mt-6 block overflow-x-auto whitespace-nowrap font-mono text-[12.5px] text-text-strong-950">
                  {m.command}
                </code>
                <RollLink href={m.href} label={m.cta} className="mt-5 self-start text-text-strong-950" />
              </Reveal>
            ))}
          </div>
        </section>

        {/* Closing */}
        <section className={cn(container, 'pt-16 sm:pt-24 lg:pt-32')}>
          <Reveal className="flex flex-col items-start gap-8 rounded-card bg-text-strong-950/[0.035] p-8 sm:p-14 lg:flex-row lg:items-end lg:justify-between">
            <div>
              <h2 className={cn(SCENE_COPY_TITLE_CLASS, 'max-w-[640px] text-balance')}>
                One binary. Every local agent in sync.
              </h2>
              <p className={SCENE_COPY_DESCRIPTION_CLASS}>
                Install in ten seconds, run <InlineCode>agents setup --all</InlineCode>, and every
                coding agent on your machine shares one local MCP server.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <SitePill href="/docs/quickstart">Get started</SitePill>
              <SitePill href="/docs/integrations" variant="soft">
                Connect agents
              </SitePill>
            </div>
          </Reveal>
        </section>
      </main>

      <SiteFooter />
    </div>
  );
}
