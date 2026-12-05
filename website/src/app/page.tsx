import Link from 'next/link';

export default function HomePage() {
  return (
    <main className="flex flex-1 flex-col items-center justify-center px-6 py-24 text-center">
      <div className="max-w-2xl space-y-6">
        <span className="inline-block rounded-full border px-3 py-1 text-xs font-medium tracking-wide">
          LAP v0.1 Draft · Zero-Global-Daemon Tier 1
        </span>
        <h1 className="text-4xl font-bold tracking-tight sm:text-5xl">
          Local Agent Protocol
        </h1>
        <p className="text-base text-fd-muted-foreground sm:text-lg">
          Vendor-neutral protocol, layered harness drivers, and the{' '}
          <code className="rounded bg-fd-secondary px-1.5 py-0.5 text-sm">agents</code> CLI
          for peer messaging, optimistic-locked steering, worktree subagents, dynamic workflows,
          and cross-harness session search across Claude Code, Codex, OpenCode, and ACP harnesses.
        </p>
        <div className="flex flex-wrap items-center justify-center gap-3 pt-2">
          <Link
            href="/docs"
            className="rounded-lg bg-fd-primary px-5 py-2.5 text-sm font-medium text-fd-primary-foreground transition hover:opacity-90"
          >
            Read Documentation
          </Link>
          <Link
            href="/docs/protocol"
            className="rounded-lg border px-5 py-2.5 text-sm font-medium transition hover:bg-fd-accent"
          >
            Protocol v0.1 Spec
          </Link>
        </div>
      </div>
    </main>
  );
}
