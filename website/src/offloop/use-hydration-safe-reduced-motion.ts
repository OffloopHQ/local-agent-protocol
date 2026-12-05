"use client"

// Ported from Offloop frontend/hooks/use-hydration-safe-reduced-motion.ts (origin/main). Imports adapted for the LAP website.

import { useReducedMotion } from "motion/react"
import { useHydrated } from "./use-hydrated"

/**
 * Motion's reduced-motion hook can resolve the browser media query before
 * React hydrates, while its server value is `null`. Marketing pages often use
 * the preference to choose different markup, so exposing the browser value on
 * the first client render would make that markup disagree with prerendered
 * HTML. Keep the shared server/client snapshot at `null`, then reveal the real
 * preference immediately after hydration.
 */
export function useHydrationSafeReducedMotion() {
  const hydrated = useHydrated()
  const reducedMotion = useReducedMotion()
  return hydrated ? reducedMotion : null
}
