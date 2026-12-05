import Link from 'next/link';

export function LapLogo({ compact = false }: { compact?: boolean }) {
  return (
    <span className="inline-flex items-center gap-2.5">
      <span className="flex h-7 w-7 items-center justify-center rounded-[9px] bg-[#26be6d] text-white shadow-sm">
        <svg
          width="16"
          height="16"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <circle cx="4" cy="4.5" r="2" fill="currentColor" />
          <circle cx="12" cy="4.5" r="2" fill="currentColor" />
          <circle cx="8" cy="12" r="2" fill="currentColor" />
          <path
            d="M5.7 5.5L7.1 10.2M10.3 5.5L8.9 10.2M6 4.5H10"
            stroke="currentColor"
            strokeWidth="1.5"
            strokeLinecap="round"
          />
        </svg>
      </span>
      <span className="text-[15px] font-semibold tracking-[-0.02em] text-[#0e121b] dark:text-[#f8fafc]">
        {compact ? 'LAP' : 'Local Agent Protocol'}
      </span>
    </span>
  );
}

const navItems = [
  { label: 'Quickstart', href: '/docs/quickstart' },
  { label: 'Sessions', href: '/docs/sessions-and-search' },
  { label: 'Worktrees', href: '/docs/subagents-and-worktrees' },
  { label: 'Workflows', href: '/docs/workflows' },
  { label: 'CLI', href: '/docs/cli' },
];

export function SiteHeader() {
  return (
    <header className="sticky top-0 z-40 w-full bg-[#fcfcfb]/80 backdrop-blur-md dark:bg-[#0d0f0e]/80">
      <div className="mx-auto flex h-16 max-w-[1160px] items-center justify-between px-5 sm:px-6">
        <Link href="/" className="transition-opacity hover:opacity-85">
          <LapLogo />
        </Link>

        <nav className="hidden items-center gap-1 md:flex" aria-label="Primary">
          {navItems.map((item) => (
            <Link
              key={item.href}
              href={item.href}
              className="rounded-full px-3.5 py-1.5 text-[14px] font-medium text-[#525866] transition-colors hover:bg-[#f4f5f2] hover:text-[#0e121b] dark:text-[#99a0ae] dark:hover:bg-[#151816] dark:hover:text-[#f8fafc]"
            >
              {item.label}
            </Link>
          ))}
        </nav>

        <div className="flex items-center gap-2">
          <a
            href="https://github.com/OffloopHQ/local-agent-protocol"
            target="_blank"
            rel="noreferrer"
            className="hidden rounded-full bg-[#f4f5f2] px-3.5 py-1.5 text-[13px] font-medium text-[#0e121b] transition-colors hover:bg-[#eceee9] sm:inline-flex dark:bg-[#151816] dark:text-[#f8fafc] dark:hover:bg-[#1c201d]"
          >
            GitHub
          </a>
          <Link
            href="/docs/quickstart"
            className="inline-flex h-9 items-center rounded-full bg-[#0e121b] px-4 text-[13px] font-medium text-white transition-all hover:opacity-90 active:scale-[0.98] dark:bg-[#f8fafc] dark:text-[#0d0f0e]"
          >
            Get Started
          </Link>
        </div>
      </div>
    </header>
  );
}
