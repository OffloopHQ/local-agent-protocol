// Ported from Offloop frontend/src/pages/public/website/content/motion.ts (origin/main). Imports adapted for the LAP website.
import { uiMotionPhysicsSpring } from "./motion"
import { type Transition, useSpring } from "motion/react"
import { useEffect, useRef, useState } from "react"
import type { MotionPreference, StoryboardStep } from "./site-types"
import { INTRO_SPRING, QUICK_SPRING, REDUCED_SPRING } from "./site-tokens"

export const withDelay = (transition: Transition, delay: number): Transition => ({
  ...transition,
  delay,
})

export function useSceneStage(steps: readonly StoryboardStep[], enabled: boolean) {
  const [stage, setStage] = useState(0)

  // Reset to the first stage during render whenever the storyboard restarts
  // (steps swap out, or playback toggles), so the timeline below never has to
  // flash a stale stage through an extra commit.
  const [prevKey, setPrevKey] = useState<{ steps: readonly StoryboardStep[]; enabled: boolean }>({
    steps,
    enabled,
  })
  if (prevKey.steps !== steps || prevKey.enabled !== enabled) {
    setPrevKey({ steps, enabled })
    setStage(0)
  }

  useEffect(() => {
    if (!enabled) {
      return
    }

    const timers = steps.map(({ stage: nextStage, at }) =>
      window.setTimeout(() => setStage(nextStage), at)
    )

    return () => {
      for (const timer of timers) {
        window.clearTimeout(timer)
      }
    }
  }, [enabled, steps])

  return stage
}

export const introMotion = (
  reduceMotion: MotionPreference,
  {
    x = 0,
    y = 16,
    scale = 1,
    delay = 0,
    transition = INTRO_SPRING,
  }: {
    x?: number
    y?: number
    scale?: number
    delay?: number
    transition?: Transition
  } = {}
) =>
  reduceMotion
    ? {
        initial: { opacity: 0 },
        animate: { opacity: 1 },
        transition: REDUCED_SPRING,
      }
    : {
        initial: { opacity: 0, x, y, scale },
        animate: { opacity: 1, x: 0, y: 0, scale: 1 },
        transition: withDelay(transition, delay),
      }

export const hoverLift = (reduceMotion: MotionPreference) =>
  reduceMotion
    ? undefined
    : {
        y: -1,
        scale: 1.02,
        transition: QUICK_SPRING,
      }

export const tapPress = (reduceMotion: MotionPreference) =>
  reduceMotion
    ? undefined
    : {
        scale: 0.97,
        transition: QUICK_SPRING,
      }

/**
 * Disable the document's smooth-scroll while a marketing page is mounted, then
 * restore it on unmount. Scroll-linked scenes need raw scroll position
 * (see MARKETING_SITE_RULES.md → Scroll Conversation Flow). Reading pages with
 * native anchor navigation retain the global smooth-scroll policy instead.
 */
export function useLockSmoothScroll() {
  useEffect(() => {
    const root = document.documentElement
    const previous = root.style.scrollBehavior
    root.style.scrollBehavior = "auto"
    return () => {
      root.style.scrollBehavior = previous
    }
  }, [])
}

/**
 * Pointer-follow "magnetic" pull for a CTA. The element drifts toward the
 * cursor while it's within `radius` and springs back to rest on leave. Spread
 * the returned `x`/`y` motion values onto a `motion.*` element's `style` and
 * attach `ref` to the same node. Honors reduced-motion (returns parked values
 * and never listens for pointer movement).
 */
export function useMagnetic(
  reduceMotion: MotionPreference,
  { strength = 0.3, radius = 90 }: { strength?: number; radius?: number } = {}
) {
  const ref = useRef<HTMLElement | null>(null)
  const x = useSpring(0, uiMotionPhysicsSpring.magnetic)
  const y = useSpring(0, uiMotionPhysicsSpring.magnetic)

  useEffect(() => {
    if (reduceMotion) return
    const el = ref.current
    if (!el) return

    const onMove = (event: PointerEvent) => {
      const rect = el.getBoundingClientRect()
      const dx = event.clientX - (rect.left + rect.width / 2)
      const dy = event.clientY - (rect.top + rect.height / 2)
      if (Math.hypot(dx, dy) > radius) {
        x.set(0)
        y.set(0)
        return
      }
      x.set(dx * strength)
      y.set(dy * strength)
    }
    const reset = () => {
      x.set(0)
      y.set(0)
    }

    window.addEventListener("pointermove", onMove, { passive: true })
    el.addEventListener("pointerleave", reset)
    return () => {
      window.removeEventListener("pointermove", onMove)
      el.removeEventListener("pointerleave", reset)
      reset()
    }
  }, [reduceMotion, strength, radius, x, y])

  return { ref, x, y }
}

const SCRAMBLE_GLYPHS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz#%&*+<>"

/**
 * Decode/"scramble-into-place" reveal for a short heading. SSR and reduced-
 * motion render the final text immediately (so the H1 is always in the DOM for
 * crawlers); the scramble only plays as a client-side enhancement after mount.
 * Use sparingly — one accent heading per page at most (MARKETING_SITE_RULES.md → Motion).
 */
export function useTextScramble(
  text: string,
  reduceMotion: MotionPreference,
  { enabled = true, framesPerChar = 2 }: { enabled?: boolean; framesPerChar?: number } = {}
) {
  const [display, setDisplay] = useState(text)

  useEffect(() => {
    if (reduceMotion || !enabled) {
      setDisplay(text)
      return
    }
    let frame = 0
    let raf = 0
    const total = text.length
    const step = () => {
      const revealed = Math.floor(frame / framesPerChar)
      let out = ""
      for (let i = 0; i < total; i++) {
        const char = text[i] ?? ""
        if (i < revealed || char === " ") {
          out += char
        } else {
          out += SCRAMBLE_GLYPHS[Math.floor(Math.random() * SCRAMBLE_GLYPHS.length)]
        }
      }
      setDisplay(out)
      frame += 1
      if (revealed <= total) {
        raf = requestAnimationFrame(step)
      } else {
        setDisplay(text)
      }
    }
    raf = requestAnimationFrame(step)
    return () => cancelAnimationFrame(raf)
  }, [text, reduceMotion, enabled, framesPerChar])

  return display
}
