// Ported from Offloop frontend/ui/src/components/focus-feedback.ts (origin/main). Imports adapted for the LAP website.
/** Ordinary actions use a distinct neutral focus fill; their owner keeps selection. */
export const actionFocusClassName =
  "outline-none [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])]:bg-bg-soft-200 forced-colors:focus-visible:outline-solid forced-colors:focus-visible:outline-2 forced-colors:focus-visible:-outline-offset-2 forced-colors:focus-visible:outline-[Highlight]"

/** Text-bearing colored surfaces retain their face while exposing keyboard location. */
export const textFocusClassName =
  "outline-none [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])]:underline [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])]:decoration-current [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])]:underline-offset-2 [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])_[data-focus-label]]:underline [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])_[data-focus-label]]:decoration-current [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])_[data-focus-label]]:underline-offset-2 forced-colors:focus-visible:outline-solid forced-colors:focus-visible:outline-2 forced-colors:focus-visible:-outline-offset-2 forced-colors:focus-visible:outline-[Highlight]"

/**
 * The media veil for react-aria hosts whose focus lands on an inner element
 * (e.g. `Radio`, whose input is visually hidden): keyed on `data-focus-visible`.
 */
export const mediaFocusVisibleDataClassName =
  "isolate outline-none after:pointer-events-none after:z-30 after:absolute after:inset-0 after:rounded-[inherit] data-focus-visible:after:bg-bg-strong-950/15 forced-colors:data-focus-visible:outline-solid forced-colors:data-focus-visible:outline-2 forced-colors:data-focus-visible:-outline-offset-2 forced-colors:data-focus-visible:outline-[Highlight]"

/** Image-only relative hosts: never apply this veil above captions or sibling actions. */
export const mediaFocusClassName =
  "isolate outline-none after:pointer-events-none after:z-30 after:absolute after:inset-0 after:rounded-[inherit] [&:focus-visible:not(:disabled):not([aria-disabled=true]):not([data-disabled])]:after:bg-bg-strong-950/15 forced-colors:focus-visible:outline-solid forced-colors:focus-visible:outline-2 forced-colors:focus-visible:-outline-offset-2 forced-colors:focus-visible:outline-[Highlight]"

/**
 * Whether focus on this element is keyboard-visible. Script focus that follows a
 * tap or click (an overlay's initial focus, focus return) is not, so focus-opened
 * labels such as tooltips must not appear for it. Falls back to visible where the
 * selector is unsupported.
 */
export function isFocusVisible(element: Element) {
  try {
    return element.matches(":focus-visible")
  } catch {
    return true
  }
}
