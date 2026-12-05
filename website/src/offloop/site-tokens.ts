// Ported from Offloop frontend/src/pages/public/website/content/tokens.ts (origin/main). Imports adapted for the LAP website.
import { cn } from "./cn"
import { uiMotionSpring } from "./motion"
import type { Transition } from "motion/react"

export const INTRO_SPRING: Transition = uiMotionSpring.entrance

export const QUICK_SPRING: Transition = uiMotionSpring.quick

export const REDUCED_SPRING: Transition = uiMotionSpring.reduced

export const WAITING_LETTER_SPRING: Transition = uiMotionSpring.quick

// ── Marketing typography ───────────────────────────────────────────────────
// Horizontal page inset of the public website: 20px on phones, 36px from `sm`.
// The top nav (and anything that mirrors it) must share this inset with the
// page sections and the footer, so the logo, section copy and footer wordmark
// start on the same x. The nav used a bespoke 28px here and sat 8px outside
// everything below it.
export const PAGE_INSET_X_CLASS = "px-5 sm:px-9"

// Soft white text on the site's dark surfaces (the static dark nav). White 80%
// held ≥8.9:1 in the retired home video hero's dark top band, where the nav
// sat; a new dark surface re-measures before reusing it.
export const HERO_SOFT_TEXT_CLASS = "text-white/80"

// Denton is the single display family for every marketing heading — hero, page
// H1, section H2, card H3. See MARKETING_SITE_RULES.md → Typography. Alpha Lyrae is
// retired from the site and has no web @font-face. Sizes/leading live at the call site; these tokens own
// family + weight + color so headings cannot drift apart again.
// `display-face-cjk` is the CJK half of this face contract (globals.css): the
// Denton stack has no CJK, so a CJK heading renders in the platform Ming/Song
// face and needs `palt` to stop 、。「」（） occupying a full em. It rides these
// tokens, so anything composed from them inherits it — but only those: a few
// display headings on localized routes hand-write the same three declarations
// instead of importing the token (SummaryTail, mdx-components' article lede) and are therefore NOT shaped. Folding them
// onto the token needs its own measurement; see
// docs/ui/assets/cjk-display-line-breaking/REVIEW.md.
export const DISPLAY_HEADING_CLASS =
  "display-face-cjk font-[family-name:var(--font-denton)] [font-variation-settings:'wdth'_350,'wght'_420] text-text-strong-950"

export const SECTION_COPY_TITLE_CLASS =
  "display-face-cjk font-[family-name:var(--font-denton)] [font-variation-settings:'wdth'_350,'wght'_420] text-[36px] leading-[44px] tracking-[0.36px] text-text-strong-950"

// ── Marketing display ramp (size / leading / tracking) ─────────────────────
// The `text-marketing-display-*` / `text-marketing-wordmark` utilities are the
// site's Denton type tokens (globals.css @theme, exported to Figma as
// offloop/type/marketing-*); they pair with DISPLAY_HEADING_CLASS (family +
// weight + color). Everything set in Inter uses the PRODUCT scale
// (`text-label-*` / `text-paragraph-*` / `text-title-*`), which carries the
// Inter dynamic-metrics tracking — never `text-[Npx] leading-*` literals.
// Both carry DISPLAY_HEADING_CLASS's `text-text-strong-950`: on a dark band add
// an explicit `text-white` after them. `display-hero` is the 72px page-H1 cut
// /features/teammates uses; the older /features/* pages still set their hero
// at 44→60px by hand and are not on this rung yet.
export const DISPLAY_HERO_CLASS = cn(DISPLAY_HEADING_CLASS, "text-marketing-display-hero")
export const DISPLAY_CARD_TITLE_CLASS = cn(DISPLAY_HEADING_CLASS, "text-marketing-display-card")

// ── Shared scene copy block ────────────────────────────────────────────────
// EVERY scene with a big title (+ description) uses these — Work, Loops,
// Connectors, Pricing and FAQ. One rule drives the type: the authored 64px
// Denton display cut (Figma 35-13 / 197-7778) wherever the composition fits,
// stepping down to the 36px section ramp below that. Before this, Connectors
// was pinned at 36px, Pricing at 36px and FAQ carried its own hand-written
// 44/56px — three different titles on three different left edges.
//
// The 64px display cut holds until it genuinely cannot fit (walkthrough call,
// 2026-07-20 — the old 1256px viewport gate stepped down while the copy
// column could still set 64px comfortably). The title's own measure is the
// 424px column (stacked full-width below `md`), which sets 64px fine all the
// way down; only sub-`sm` phones actually run out of line length.
export const SCENE_COPY_TITLE_CLASS = cn(
  DISPLAY_HEADING_CLASS,
  "text-marketing-display-section max-sm:text-[36px] max-sm:leading-[44px] max-sm:tracking-[0.36px]"
)
// `max-w` rather than a fixed `w`: a definite 365px width becomes the grid
// track's minimum and overflows a phone's 335px content box (the pinned build
// never rendered this copy on mobile, so it could afford the fixed width).
export const SCENE_COPY_DESCRIPTION_CLASS =
  "mt-[23px] w-full max-w-[365px] text-paragraph-sm text-text-soft-500"

export const COMPOSER_DOCK = {
  waitingToComposerGap: 16,
} as const
