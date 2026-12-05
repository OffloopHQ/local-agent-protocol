// Ported from Offloop frontend/hooks/useElementWidth.ts (origin/main). Imports adapted for the LAP website.
import { useEffect, useLayoutEffect, useRef, useState } from "react"

const useIsoLayoutEffect = typeof window === "undefined" ? useEffect : useLayoutEffect

/**
 * Tracks the rendered width (px) of a referenced element via ResizeObserver.
 *
 * Returns `0` until the first measurement (SSR / before mount), so callers must
 * treat `0` as "unknown — assume widest" rather than "narrow". This keeps
 * width-driven responsive layouts measuring the element's *actual* box, which is
 * what we want for surfaces whose available width depends on sibling panels
 * (e.g. the channel main region shrinks when sidebars are open) rather than the
 * viewport width or a device-type flag.
 */
export function useElementWidth<T extends HTMLElement = HTMLDivElement>() {
  const ref = useRef<T | null>(null)
  const observedWidthRef = useRef(0)
  const [width, setWidth] = useState(0)

  useIsoLayoutEffect(() => {
    const el = ref.current
    if (!el || typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0]
      if (!entry) return

      // ResizeObserver delivers the browser's already-computed box after layout
      // and before paint. Using that first delivery as the seed avoids forcing a
      // synchronous layout during the mounting passive-effect flush.
      const nextWidth = entry.contentRect.width
      if (observedWidthRef.current === nextWidth) return
      observedWidthRef.current = nextWidth
      setWidth(nextWidth)
    })
    observer.observe(el)
    return () => observer.disconnect()
  }, [])

  return [ref, width] as const
}
