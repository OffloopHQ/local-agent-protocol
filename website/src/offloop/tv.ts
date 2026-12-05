// Ported from Offloop frontend/ui/src/utils/tv.ts (origin/main). Imports adapted for the LAP website.
import { createTV } from "tailwind-variants"
import { customTwMerge } from "./cn"

// tailwind-variants v2 loads tailwind-merge LAZILY in the browser (sync
// require on the server, async import on the client), so the first client
// renders — including hydration — produce UNMERGED class strings while the
// server HTML is merged. That guarantees a hydration mismatch on every
// SSR'd tv component (first hit: the marketing home reusing chat surfaces).
// Fix: disable tv's built-in merge entirely and pipe every result through
// our own synchronous customTwMerge (same class-group config), which is
// deterministic on both sides. Always import tv from here — never from
// "tailwind-variants" directly.
const rawTV = createTV({ twMerge: false })

type RawTV = typeof rawTV
type SlotFn = (...args: unknown[]) => unknown

function mergeResult(result: unknown): unknown {
  return typeof result === "string" ? customTwMerge(result) : result
}

export const tv: RawTV = ((options: Parameters<RawTV>[0], config: Parameters<RawTV>[1]) => {
  const component = rawTV(options, config ? { ...config, twMerge: false } : undefined)
  const wrapped = (...args: unknown[]) => {
    const out = (component as SlotFn)(...args)
    if (typeof out === "string") return customTwMerge(out)
    if (out && typeof out === "object") {
      // Slots mode: an object of per-slot class functions.
      const slots: Record<string, unknown> = {}
      for (const key of Object.keys(out)) {
        const slot = (out as Record<string, unknown>)[key]
        slots[key] =
          typeof slot === "function"
            ? (...slotArgs: unknown[]) => mergeResult((slot as SlotFn)(...slotArgs))
            : slot
      }
      return slots
    }
    return out
  }
  // Preserve tv statics (variantKeys, extend, base, slots, variants, …).
  return Object.assign(wrapped, component)
}) as RawTV

export type { VariantProps } from "tailwind-variants"
