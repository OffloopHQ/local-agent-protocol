// Ported from Offloop frontend/ui/src/utils/cn.ts (origin/main). Imports adapted for the LAP website.
import clsx, { type ClassValue } from "clsx"
import { extendTailwindMerge } from "tailwind-merge"

export type { ClassValue } from "clsx"

// Every `--text-*` family in the @theme blocks must be listed here, or
// tailwind-merge cannot tell the utility apart from a text COLOR: it then lets a
// later `text-<color>` win and silently drops the font size. (That is how
// `text-ui-label` on the tooltip vanished behind `text-text-white-0`.)
const typographyConfig = {
  title: ["h1", "h2", "h3", "h4", "h5", "h6"],
  label: ["xl", "lg", "md", "sm", "xs", "2xs", "17", "15", "13"],
  paragraph: ["xl", "lg", "md", "sm", "xs", "17", "15", "13"],
  subheading: ["md", "sm", "xs", "2xs"],
  doc: ["label", "paragraph"],
  ui: ["overline", "micro", "badge", "caption", "label", "tab", "body", "body-relaxed", "title"],
  chat: ["bubble", "title", "status"],
  mono: ["caption", "output"],
  exec: ["badge", "symbol", "meta", "title", "compact-title", "count"],
  "workspace-empty": [
    "heading",
    "card-title",
    "card-title-compact",
    "card-subtitle",
    "invite-pill",
    "invite-pill-large",
    "count",
    "count-large",
  ],
  // Marketing (public site) display ramp — globals.css `--text-marketing-*`.
  marketing: ["display-hero", "display-section", "display-card", "wordmark"],
}

const typographyPatterns = Object.entries(typographyConfig).flatMap(([category, sizes]) =>
  sizes.map((size) => `${category}-${size}`)
)

// The fixed numeric radius ladder (--sem-radius-* → --radius-* in @theme; see
// docs/workspace-figma-reskin/radius-tokens.md). Keep in sync with globals.css.
const radiusLadder = [
  "2",
  "3",
  "4",
  "6",
  "7",
  "8",
  "10",
  "12",
  "14",
  "15",
  "16",
  "18",
  "20",
  "22",
  "24",
  "28",
  "36",
  "card",
]

export const twMergeConfig = {
  extend: {
    theme: { "font-weight": ["sidebar"] },
    classGroups: {
      "font-size": [{ text: typographyPatterns }],
      // Custom radius scale so `rounded-16` and friends conflict-resolve
      // against each other and `rounded-full` (needed by the component-owned
      // Button/Select radius + `shape="pill"`).
      rounded: [{ rounded: radiusLadder }],
      // Custom box-shadow utilities (AlignUI tokens.css + the globals.css
      // ladder) so a caller `shadow-xl` conflict-resolves against e.g. the
      // popover menu variant's `shadow-regular-md` instead of both surviving.
      shadow: [
        {
          shadow: [
            "regular-xs",
            "regular-sm",
            "regular-md",
            "float",
            "default",
            "tooltip",
            "toggle-switch",
            "custom-xs",
            "custom-sm",
            "custom-md",
            "custom-lg",
            "fancy-buttons-neutral",
            "fancy-buttons-primary",
            "fancy-buttons-stroke",
            "button-primary-focus",
            "button-important-focus",
            "button-danger-focus",
          ],
        },
      ],
    },
  },
}

// Exported for @/utils/tv, which pipes tailwind-variants output through this
// merger synchronously (tv v2's built-in twMerge loads tailwind-merge lazily
// in the browser, so hydration renders unmerged strings → SSR mismatch).
export const customTwMerge = extendTailwindMerge(twMergeConfig)

export function cn(...classes: ClassValue[]) {
  return customTwMerge(clsx(...classes))
}
