"use client"

// Ported from Offloop frontend/src/pages/public/website/primitives/site-ui.tsx (origin/main). Imports adapted for the LAP website; the analytics CTA hooks are dropped.
import { cn } from "./cn"
import { textFocusClassName } from "./focus-feedback"
import { type HTMLMotionProps, motion } from "motion/react"
import type { ReactNode } from "react"
import { hoverLift, tapPress, useMagnetic } from "./site-motion"
import { INTRO_SPRING, QUICK_SPRING } from "./site-tokens"
import type { MotionPreference } from "./site-types"
import { requiresWholeWordReveal } from "./summary-text"
import { useHydrationSafeReducedMotion } from "./use-hydration-safe-reduced-motion"

// ── Buttons ─────────────────────────────────────────────────────────────────
// One marketing button system. Every CTA on the site (nav, footer, pricing,
// hero-adjacent surfaces) should read from this so padding, radius, type, and
// the hover/press feel never drift. See MARKETING_SITE_RULES.md → Interaction.

export type SiteButtonVariant = "primary" | "glass" | "soft" | "inverse"

const SITE_BUTTON_VARIANT: Record<SiteButtonVariant, string> = {
  // Filled brand button. Inverts to solid fg on hover (matches the existing nav
  // sign-in / pricing primary CTA treatment).
  primary:
    "bg-primary text-primary-fg hover:bg-text-strong-950 [&:focus-visible:not([aria-disabled=true])]:bg-[color-mix(in_oklab,var(--color-primary),var(--color-primary-fg)_28%)]",
  // Frosted pill for dark/photographic surfaces (the hero).
  glass:
    "bg-white/10 text-white backdrop-blur-md hover:bg-white/15 [&:focus-visible:not([aria-disabled=true])]:bg-white/25",
  // Quiet tinted pill for secondary actions on light/dark page surfaces.
  soft: "bg-text-strong-950/[0.06] text-text-strong-950 hover:bg-text-strong-950/10 [&:focus-visible:not([aria-disabled=true])]:bg-text-strong-950/15",
  // Solid high-contrast pill for `FEATURE_INVERSE` bands (`bg-bg-strong-950`).
  inverse:
    "bg-text-on-inverse text-bg-strong-950 hover:opacity-90 [&:focus-visible:not([aria-disabled=true])]:opacity-85",
}

export function siteButtonClass(variant: SiteButtonVariant, className?: string) {
  return cn(
    "group relative inline-flex items-center justify-center gap-1.5 overflow-hidden rounded-full px-4 py-[9px] text-label-13 transition-colors duration-200 ease-entrance",
    SITE_BUTTON_VARIANT[variant],
    textFocusClassName,
    className
  )
}

/**
 * CSS-only diagonal light sweep across a filled button on hover. Decorative, so
 * it is hidden entirely under reduced-motion. Place inside a `group` element
 * (e.g. anything built with `siteButtonClass`).
 */
export function SiteButtonSheen() {
  return (
    <span
      aria-hidden="true"
      data-site-button-sheen=""
      // motion-exception: authored 650ms CTA sheen sweep (choreographed showcase)
      className="pointer-events-none absolute inset-0 -translate-x-[150%] skew-x-[-20deg] bg-gradient-to-r from-transparent via-white/25 to-transparent transition-transform duration-[650ms] ease-entrance group-hover:translate-x-[150%] motion-reduce:hidden"
    />
  )
}

type SiteButtonProps = Omit<HTMLMotionProps<"a">, "ref"> & {
  variant?: SiteButtonVariant
  reduceMotion: MotionPreference
  sheen?: boolean
  className?: string
  children: ReactNode
}

/**
 * Anchor-flavoured marketing button with the shared lift + press spring and an
 * optional sheen (on by default for the filled `primary` variant). For
 * TanStack `<Link>` CTAs (which need typed `to`/`search`), apply
 * `siteButtonClass(...)` + `hoverLift`/`tapPress` to a `MotionLink` instead and
 * drop in `<SiteButtonSheen />` — same visual result.
 */
export function SiteButton({
  variant = "primary",
  reduceMotion,
  sheen,
  className,
  children,
  ...rest
}: SiteButtonProps) {
  const showSheen = sheen ?? variant === "primary"
  return (
    <motion.a
      className={siteButtonClass(variant, className)}
      whileHover={hoverLift(reduceMotion)}
      whileTap={tapPress(reduceMotion)}
      transition={QUICK_SPRING}
      {...rest}
    >
      {showSheen && <SiteButtonSheen />}
      <span className="relative z-10 inline-flex items-center gap-1.5">{children}</span>
    </motion.a>
  )
}

// ── Letter-roll hover ────────────────────────────────────────────────────────
// The site's pointer-hover affordance (see MARKETING_SITE_RULES.md → Interaction).
// Keyboard focus follows the product focus contract independently of this motion.
// Each character sits in an overflow-clipped box with a
// duplicate stacked one line below; on hover the stack rolls up, staggered per
// character (Codrops "stagger reveal for text" family). Put `group` on the hover
// root (the link). Reduced-motion users get a plain static label.
const ROLL_EASE = "ease-entrance"

export function HoverRoll({ text, className }: { text: string; className?: string }) {
  const reduceMotion = useHydrationSafeReducedMotion()
  if (reduceMotion) {
    return <span className={className}>{text}</span>
  }
  // Separate inline boxes break contextual shaping (Arabic/Urdu) and detach
  // combining vowels/accents. Roll those labels as one typographic unit.
  const preserveShaping = requiresWholeWordReveal(text)
  const chars = preserveShaping ? [text] : Array.from(text)
  return (
    <span className={cn("relative inline-flex", className)}>
      {/* Real text for assistive tech + copy/paste; the rolling layers below are decorative. */}
      <span className="sr-only">{text}</span>
      <span aria-hidden="true" className="inline-flex">
        {chars.map((char, index) => {
          const glyph = char === " " ? " " : char
          const delay = `${index * 18}ms`
          return (
            <span
              // biome-ignore lint/suspicious/noArrayIndexKey: fixed label, stable order.
              key={`${char}-${index}`}
              className={cn(
                "relative inline-block overflow-hidden",
                preserveShaping ? "whitespace-nowrap leading-normal" : "leading-[1.15]"
              )}
            >
              <span
                className={cn(
                  // motion-exception: authored 420ms staggered letter-roll (Codrops hover language)
                  "block transition-transform duration-[420ms] group-hover:-translate-y-full",
                  ROLL_EASE
                )}
                style={{ transitionDelay: delay }}
              >
                {glyph}
              </span>
              <span
                className={cn(
                  // motion-exception: authored 420ms staggered letter-roll (Codrops hover language)
                  "absolute left-0 top-0 block translate-y-full transition-transform duration-[420ms] group-hover:translate-y-0",
                  ROLL_EASE
                )}
                style={{ transitionDelay: delay }}
              >
                {glyph}
              </span>
            </span>
          )
        })}
      </span>
    </span>
  )
}

// ── Magnetic pull ────────────────────────────────────────────────────────────
// Wraps a single prominent CTA so it drifts toward the cursor and springs back
// on leave. Keep it to one or two hero-adjacent buttons per page (MARKETING_SITE_RULES.md
// → Interaction). Reduced-motion users get a static inline-block wrapper.

export function Magnetic({
  children,
  reduceMotion,
  className,
  strength,
  radius,
}: {
  children: ReactNode
  reduceMotion: MotionPreference
  className?: string
  strength?: number
  radius?: number
}) {
  const { ref, x, y } = useMagnetic(reduceMotion, { strength, radius })
  return (
    <motion.span
      ref={ref as React.Ref<HTMLSpanElement>}
      className={cn("inline-block", className)}
      style={{ x, y }}
    >
      {children}
    </motion.span>
  )
}

// ── Scroll reveal ────────────────────────────────────────────────────────────
// Reveals content the first time it scrolls into view. For the static marketing
// pages (blog / faq / pricing / article) that are NOT on the pinned scrub
// engine — those scenes drive motion from raw scroll position instead.

export function Reveal({
  children,
  className,
  fadeIn = true,
  y = 18,
  delay = 0,
  once = true,
}: {
  children: ReactNode
  className?: string
  fadeIn?: boolean
  y?: number
  delay?: number
  once?: boolean
}) {
  const reduceMotion = useHydrationSafeReducedMotion()
  if (reduceMotion) {
    return <div className={className}>{children}</div>
  }
  return (
    <motion.div
      className={className}
      initial={fadeIn ? { opacity: 0, y } : { y }}
      whileInView={fadeIn ? { opacity: 1, y: 0 } : { y: 0 }}
      viewport={{ once, margin: "0px 0px -10% 0px" }}
      transition={{ ...INTRO_SPRING, delay }}
    >
      {children}
    </motion.div>
  )
}
