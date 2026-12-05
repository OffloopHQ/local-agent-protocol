"use client"

// Ported from Offloop frontend/hooks/use-hydrated.ts (origin/main). Imports adapted for the LAP website.

import { useSyncExternalStore } from "react"

const emptySubscribe = () => () => {}

/**
 * Returns `false` on the server snapshot and during the first client paint, then
 * `true` once hydration completes — without a post-mount `setState` flash. Use
 * this instead of a `useState(false)` + `useEffect(setMounted(true))` gate so the
 * server and first client render agree.
 */
export function useHydrated() {
  return useSyncExternalStore(
    emptySubscribe,
    () => true,
    () => false
  )
}
