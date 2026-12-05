export const GITHUB_URL = 'https://github.com/OffloopHQ/local-agent-protocol';

/** The LAP mark: three sessions joined by one protocol. Drawn in the current ink, no tile. */
export function LapMark({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 20 20" fill="none" aria-hidden="true" className={className}>
      <path
        d="M4.5 5.5h11M5.3 6.9l3.9 7.2M14.7 6.9l-3.9 7.2"
        stroke="currentColor"
        strokeWidth="1.6"
        strokeLinecap="round"
      />
      <circle cx="4.5" cy="5.5" r="2.6" fill="currentColor" />
      <circle cx="15.5" cy="5.5" r="2.6" fill="currentColor" />
      <circle cx="10" cy="15" r="2.6" fill="currentColor" />
    </svg>
  );
}

export function LapLogo({ compact = false }: { compact?: boolean }) {
  return (
    <span className="inline-flex items-center gap-2 text-text-strong-950">
      <LapMark className="size-5" />
      <span className="text-label-sm">{compact ? 'LAP' : 'Local Agent Protocol'}</span>
    </span>
  );
}

export function GitHubIcon({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true" className={className}>
      <path d="M8 .2a8 8 0 0 0-2.53 15.59c.4.07.55-.17.55-.38v-1.34c-2.23.48-2.7-1.07-2.7-1.07-.36-.93-.89-1.17-.89-1.17-.73-.5.05-.49.05-.49.8.06 1.23.83 1.23.83.71 1.22 1.87.87 2.33.66.07-.52.28-.87.5-1.07-1.77-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82a7.6 7.6 0 0 1 4 0c1.53-1.03 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.28.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48v2.19c0 .21.15.46.55.38A8 8 0 0 0 8 .2Z" />
    </svg>
  );
}
