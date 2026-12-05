// Ported from Offloop frontend/src/pages/public/website/scenes/summary-text.ts (shaping guard only).

// Scripts whose glyphs depend on their neighbours (joining, conjuncts,
// combining marks) or that run right-to-left. Wrapping each character of such
// text in its own inline box breaks shaping and reorders embedded Latin words.
const SHAPED_SCRIPT_PATTERN =
  /[\p{Script=Arabic}\p{Script=Hebrew}\p{Script=Devanagari}\p{Script=Thai}\p{M}‍]/u

/** True when `text` must be animated by whole words rather than characters. */
export function requiresWholeWordReveal(text: string) {
  return SHAPED_SCRIPT_PATTERN.test(text)
}
