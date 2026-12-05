"use client"

// Ported from Offloop frontend/src/pages/public/website/primitives/browser-shell.tsx (origin/main). Imports adapted for the LAP website; a `WindowShell` sibling (same frame, title-only toolbar, unscaled body) is added for the terminal stage.

import { cn } from "./cn"
import { AddCircle } from "./icons/AddCircle"
import { AltArrowLeft } from "./icons/AltArrowLeft"
import { AltArrowRight } from "./icons/AltArrowRight"
import { Copy } from "./icons/Copy"
import { Download } from "./icons/Download"
import { Lock } from "./icons/Lock"
import { Refresh } from "./icons/Refresh"
import { Share } from "./icons/Share"
import { Sidebar } from "./icons/Sidebar"
import type { CSSProperties, ReactNode } from "react"
import { TRAFFIC_LIGHTS } from "./traffic-lights"
import { useElementWidth } from "./use-element-width"

/**
 * A macOS Safari-style browser window around a product screen (review
 * feedback 2026-08-19: "browser shell + the actual workspace page"). The
 * chrome is the reference screenshot's anatomy — traffic lights, sidebar
 * toggle, back/forward, the centered address pill (lock + host + reload),
 * download / share / new tab / tab overview on the right — drawn with the
 * product's icon set and surface tokens, so it reads as the same product in
 * both themes.
 *
 * The screen inside is authored at a FIXED natural size and scaled as one
 * unit: the window measures its own width, the stage is `transform: scale()`
 * from the top-left, and the box reserves the scaled height through
 * `aspect-ratio`, so the page never reflows the product UI — it only zooms it.
 * The stage is decorative (`inert`, `aria-hidden`, no pointer events); the
 * page copy around it carries the meaning.
 */

export type BrowserShellAddress = {
  /** Strong part of the address pill ("offloop.com"). */
  host: string
  /** Muted path after the host ("/acme/~/channels/customer-health"). */
  path?: string
}

const CHROME_HEIGHT_PX = 52

// 36px hit-box pill around a 16px glyph, the Safari toolbar rhythm. Inert
// decoration: the shell never handles pointer events.
const CHROME_BUTTON_CLASS = "grid size-7 shrink-0 place-items-center rounded-8 text-text-soft-500"
const CHROME_ICON_CLASS = "size-4"

function ChromeGlyph({ icon }: { icon: ReactNode }) {
  return (
    <span aria-hidden className={CHROME_BUTTON_CLASS}>
      {icon}
    </span>
  )
}

export function BrowserShell({
  address,
  naturalWidth,
  naturalHeight,
  children,
  className,
}: {
  address: BrowserShellAddress
  /** The screen's authored size in CSS px — scaled to the shell's width. */
  naturalWidth: number
  naturalHeight: number
  children: ReactNode
  className?: string
}) {
  // Measured by the shared ResizeObserver hook (isomorphic, no SSR layout
  // effect); `0` = not measured yet, and the stage stays invisible inside its
  // (already correctly sized) box rather than flashing at scale 1.
  const [frameRef, frameWidth] = useElementWidth<HTMLDivElement>()
  const scale = frameWidth > 0 ? frameWidth / naturalWidth : null

  return (
    <div
      className={cn(
        "flex w-full flex-col overflow-hidden rounded-16 bg-bg-white-0 shadow-[0_0_0_0.5px_var(--sem-stroke-soft-200),var(--sem-shadow-lift)]",
        className
      )}
      data-browser-shell=""
    >
      {/* Title / toolbar row */}
      <div
        className="flex shrink-0 items-center gap-2 border-b-[0.5px] border-stroke-soft-200 bg-bg-weak-50 px-3.5"
        style={{ height: CHROME_HEIGHT_PX }}
        aria-hidden
      >
        <span className="flex shrink-0 items-center gap-2 pr-1">
          {TRAFFIC_LIGHTS.map((color) => (
            <span
              key={color}
              className="size-3 rounded-full border-[0.5px] border-stroke-soft-200"
              style={{ backgroundColor: color }}
            />
          ))}
        </span>
        <ChromeGlyph icon={<Sidebar className={CHROME_ICON_CLASS} />} />
        <span className="flex shrink-0 items-center">
          <ChromeGlyph icon={<AltArrowLeft className={CHROME_ICON_CLASS} />} />
          <ChromeGlyph icon={<AltArrowRight className={cn(CHROME_ICON_CLASS, "opacity-40")} />} />
        </span>
        {/* Address pill — centered on the window, not on the leftover space. */}
        <span className="flex min-w-0 flex-1 items-center justify-center px-2">
          <span className="flex h-8 w-full max-w-[520px] min-w-0 items-center gap-2 rounded-10 bg-state-press px-3 text-label-13 text-text-strong-950">
            <Lock className="size-3.5 shrink-0 text-text-soft-500" />
            <span className="flex min-w-0 flex-1 items-center justify-center">
              <span className="truncate">
                {address.host}
                {address.path ? <span className="text-text-soft-500">{address.path}</span> : null}
              </span>
            </span>
            <Refresh className="size-3.5 shrink-0 text-text-soft-500" />
          </span>
        </span>
        <span className="flex shrink-0 items-center">
          <ChromeGlyph icon={<Download className={CHROME_ICON_CLASS} />} />
          <ChromeGlyph icon={<Share className={CHROME_ICON_CLASS} />} />
          <ChromeGlyph icon={<AddCircle className={CHROME_ICON_CLASS} />} />
          <ChromeGlyph icon={<Copy className={CHROME_ICON_CLASS} />} />
        </span>
      </div>

      {/* Scaled stage — the box holds the scaled height, the stage zooms in it. */}
      <div
        ref={frameRef}
        className="relative w-full overflow-hidden"
        style={{ aspectRatio: `${naturalWidth} / ${naturalHeight}` }}
      >
        <div
          aria-hidden
          inert
          className="pointer-events-none absolute left-0 top-0 select-none"
          style={
            {
              width: naturalWidth,
              height: naturalHeight,
              transform: `scale(${scale ?? 1})`,
              transformOrigin: "0 0",
              visibility: scale === null ? "hidden" : undefined,
            } satisfies CSSProperties
          }
        >
          {children}
        </div>
      </div>
    </div>
  )
}

/**
 * LAP addition: the same window frame, toolbar row and traffic lights as
 * `BrowserShell`, with a title pill in place of the Safari controls and an
 * unscaled body. A terminal's text has to stay readable and scroll sideways on
 * a phone, so its content reflows instead of being zoomed as one unit.
 */
export function WindowShell({
  title,
  detail,
  children,
  className,
}: {
  /** Strong part of the title pill. */
  title: string
  /** Muted text after the title. */
  detail?: string
  children: ReactNode
  className?: string
}) {
  return (
    <div
      className={cn(
        "flex w-full flex-col overflow-hidden rounded-16 bg-bg-white-0 shadow-[0_0_0_0.5px_var(--sem-stroke-soft-200),var(--sem-shadow-lift)]",
        className
      )}
      data-browser-shell=""
    >
      <div
        className="flex shrink-0 items-center gap-2 border-b-[0.5px] border-stroke-soft-200 bg-bg-weak-50 px-3.5"
        style={{ height: CHROME_HEIGHT_PX }}
        aria-hidden
      >
        <span className="flex shrink-0 items-center gap-2 pr-1">
          {TRAFFIC_LIGHTS.map((color) => (
            <span
              key={color}
              className="size-3 rounded-full border-[0.5px] border-stroke-soft-200"
              style={{ backgroundColor: color }}
            />
          ))}
        </span>
        <span className="flex min-w-0 flex-1 items-center justify-center px-2">
          <span className="flex h-8 w-full max-w-[520px] min-w-0 items-center justify-center rounded-10 bg-state-press px-3 text-label-13 text-text-strong-950">
            <span className="truncate">
              {title}
              {detail ? <span className="text-text-soft-500">{detail}</span> : null}
            </span>
          </span>
        </span>
        {/* Balances the traffic lights so the pill centers on the window. */}
        <span className="w-[52px] shrink-0 max-sm:hidden" />
      </div>
      <div className="min-w-0">{children}</div>
    </div>
  )
}
