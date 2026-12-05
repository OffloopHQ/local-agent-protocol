// Ported from Offloop frontend/components/chat/execution-cards/activity-cards/traffic-lights.ts (origin/main).
// LAP deviation: Offloop keeps the macOS system colors here (#ff736a / #febc2e / #19c332). The LAP site
// carries no green, so the three lights are graded ink instead.
export const TRAFFIC_LIGHTS = [
  "color-mix(in oklab, var(--sem-text-strong-950) 26%, transparent)",
  "color-mix(in oklab, var(--sem-text-strong-950) 18%, transparent)",
  "color-mix(in oklab, var(--sem-text-strong-950) 12%, transparent)",
] as const
