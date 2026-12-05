// Ported from Offloop frontend/ui/src/design-system/motion.ts (origin/main). Imports adapted for the LAP website.
import type { Transition } from "motion/react"
// Values of motion-curves.json / popup-motion.json / quick-motion.json, inlined.
const motionCurves = { entrance: [0.22, 1, 0.36, 1], exit: [0.4, 0, 1, 1], pulse: [0.45, 0, 0.55, 1] }
const popupMotion = { duration: 0.15, bounce: 0.1, closedScale: 0.9 }
const quickMotion = { duration: 0.3, bounce: 0.1 }

/**
 * Motion curve contract — read before adding anything here.
 *
 * 1. Animations use Motion (motion.dev) SPRINGS by default. Do not write inline
 *    `type: "spring"`, `ease: [x1, y1, x2, y2]`, `"easeOut"` / `"easeInOut"`
 *    strings, or `cubic-bezier(...)` literals in components — import a token.
 * 2. Springs use the duration + bounce model. Bounce is fixed per family
 *    (0 / 0.1 / 0.16); pick the FEEL by family and the SIZE by duration tier.
 *    Never invent a new bounce value.
 * 3. Durations come from the `uiMotionDuration` ladder. Never invent a new
 *    duration; if a tier is genuinely missing, add it here, once.
 * 4. Bezier easing (`uiMotionEase`) is reserved for the documented exceptions
 *    in docs/ui/motion.md. CSS, Web Animations and Radix can use springs too;
 *    popup motion keeps the shared spring. Exceptions use the fixed tokens
 *    below, never arbitrary control points. Retuning requires a design request.
 * 5. `uiMotionPhysicsSpring` (stiffness/damping/mass) is reserved for
 *    velocity-driven interactions: drag/gesture follow, pointer-magnetic pull,
 *    and shared-layout animations that inherit velocity. Documented exception:
 *    `uiMotionInteraction.cornerFloat` releases on a duration spring (see
 *    "Corner float" in docs/ui/motion.md).
 */

const durationSpring = (duration: number, bounce: number) =>
  ({
    type: "spring",
    duration,
    bounce,
  }) satisfies Transition

// The duration ladder. Springs below are built from these tiers; use them
// directly for timeouts/cleanup that must match a spring's settle time.
export const uiMotionDuration = {
  instant: 0,
  reduced: 0.01,
  fast: 0.12,
  popup: popupMotion.duration,
  micro: 0.2,
  quick: quickMotion.duration,
  snap: 0.4,
  entrance: 0.5,
  indeterminateProgress: 2,
} as const

// Default springs. Pick by size of the change, not by component name:
//   micro     — hover, press, icon swaps, small in-place state
//   quick     — default state change: reveals, toggles, list items, cards
//   entrance  — panel / page / large content entrances
//   snap      — tactile "click into place" (step indicators)
//   bouncy    — explicitly playful pop-ins (prompt bubbles)
//   crisp     — utility motion that must not overshoot (composer accessories)
export const uiMotionSpring = {
  popup: durationSpring(uiMotionDuration.popup, popupMotion.bounce),
  reduced: durationSpring(uiMotionDuration.reduced, 0),
  micro: durationSpring(uiMotionDuration.micro, 0.1),
  quick: durationSpring(uiMotionDuration.quick, quickMotion.bounce),
  entrance: durationSpring(uiMotionDuration.entrance, 0.1),
  snap: durationSpring(uiMotionDuration.snap, 0.16),
  bouncy: durationSpring(uiMotionDuration.entrance, 0.16),
  crisp: durationSpring(uiMotionDuration.micro, 0),
  commandFeedback: durationSpring(uiMotionDuration.quick, 0),
} as const satisfies Record<string, Transition>

// Physics springs — only when the interaction carries velocity (drag, pointer
// follow, shared layout). For everything else use uiMotionSpring.
export const uiMotionPhysicsSpring = {
  // Shared-layout / height-resize spring for message lists, CoT blocks and
  // sidebars: stiff enough to track content, damped enough not to wobble text.
  layout: {
    type: "spring",
    stiffness: 420,
    damping: 36,
    mass: 0.58,
  },
  gesture: {
    type: "spring",
    stiffness: 520,
    damping: 34,
    mass: 0.72,
  },
  // Rail selection travels several item heights; a heavier, softer spring keeps
  // click retargeting and drag release readable without changing pointer tracking.
  sidebarSelection: {
    type: "spring",
    stiffness: 400,
    damping: 32,
    mass: 0.8,
  },
  magnetic: {
    type: "spring",
    stiffness: 220,
    damping: 18,
    mass: 0.45,
  },
} as const satisfies Record<string, Transition>

// Bezier easing for the documented exceptions ONLY (rule 4 above). The curve
// numbers live in ONE place — ui/src/design-system/motion-curves.json. This module derives
// the JS forms; `pnpm gen:motion-ease` derives the CSS forms
// (ui/styles/motion-ease.generated.css: --ease-* vars + ease-* Tailwind
// utilities), and `pnpm check:motion-tokens` fails if that file is stale.
type Bezier = [number, number, number, number]

export const uiMotionEase = {
  entrance: motionCurves.entrance as Bezier,
  exit: motionCurves.exit as Bezier,
  // Oscillating loops (breathe/float/pulse) — never for state transitions.
  pulse: motionCurves.pulse as Bezier,
  linear: "linear",
} as const

// CSS string forms of uiMotionEase for inline styles / Web Animations API.
export const uiMotionEaseCss = {
  entrance: `cubic-bezier(${uiMotionEase.entrance.join(", ")})`,
  exit: `cubic-bezier(${uiMotionEase.exit.join(", ")})`,
  pulse: `cubic-bezier(${uiMotionEase.pulse.join(", ")})`,
} as const

export const uiMotionInteraction = {
  popup: {
    closed: { opacity: 0, scale: popupMotion.closedScale },
    open: { opacity: 1, scale: 1 },
  },
  fileCard: {
    rest: {
      y: 0,
      scale: 1,
      "--file-card-shadow": "0px 0px 0px 0px var(--file-card-shadow-color)",
      "--file-card-shadow-opacity": "0%",
    },
    hover: {
      y: -1,
      scale: 1,
      "--file-card-shadow": "0px 4px 12px -8px var(--file-card-shadow-color)",
      "--file-card-shadow-opacity": "100%",
    },
    tap: { y: -1, scale: 0.997 },
    spring: uiMotionSpring.quick,
  },
  emptyStateCard: {
    hoverScale: 1.1,
    siblingScale: 0.95,
    tiltMaxDeg: 24,
    perspective: 600,
    transitionMs: 300,
    spring: uiMotionSpring.quick,
  },
  composer: {
    accessorySpring: uiMotionSpring.crisp,
    attachmentSpring: uiMotionSpring.crisp,
    replySpring: uiMotionSpring.crisp,
    suggestionSpring: uiMotionSpring.crisp,
    accessoryOffsetY: 6,
    accessoryScale: 0.98,
  },
  // Corner-docked floating panel (the getting-started list). A
  // release can cross the whole surface, so it travels on the long entrance
  // spring along one straight path instead of `uiMotionPhysicsSpring.gesture`:
  // that short spring reaches several times the hand's speed within a few
  // frames over such distances. Host changes settle on the default state
  // change; a held panel lifts slightly.
  cornerFloat: {
    liftScale: 1.02,
    liftSpring: uiMotionSpring.micro,
    releaseSpring: uiMotionSpring.entrance,
    settleSpring: uiMotionSpring.quick,
  },
  // Reaction pill presence (local gestures only) and press. Enter is a list
  // item reveal; exit and press are small in-place state.
  reactionPill: {
    closed: { opacity: 0, scale: 0.8 },
    open: { opacity: 1, scale: 1 },
    pressScale: 0.92,
    enterSpring: uiMotionSpring.quick,
    // Press runs as a native CSS transition: lib/ui/motion-css.ts derives it
    // from uiMotionSpring.micro.
    exitSpring: uiMotionSpring.micro,
  },
} as const

export function reducedMotionTransition(): Transition {
  return { duration: uiMotionDuration.reduced, ease: uiMotionEase.linear }
}
