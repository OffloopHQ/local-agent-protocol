"use client"

// Ported from Offloop frontend/src/pages/public/website/primitives/capability-sequence.tsx (origin/main). Imports adapted for the LAP website; the i18n label is a plain string, and a labelled tab rail (`rail="tabs"`) is added.

import { cn } from "./cn"
import { actionFocusClassName } from "./focus-feedback"
import { animate, type MotionValue, motion, useInView, useMotionValue } from "motion/react"
import { type ReactNode, useEffect, useRef, useState } from "react"
import { createPortal } from "react-dom"
import { tapPress } from "./site-motion"
import { useHydrationSafeReducedMotion } from "./use-hydration-safe-reduced-motion"

/**
 * The frame ticker's own progress rail: one track per frame, the active one
 * filling at constant velocity across `intervalMs`. It is what makes the loop
 * legible (you can see the next frame coming) AND controllable — each track is
 * a button that jumps to its frame, and focusing one pauses the loop through
 * the stage's focus handlers, exactly like hovering does.
 */
function StageProgressRail({
  count,
  labels,
  index,
  progress,
  onSelect,
  reduceMotion,
}: {
  count: number
  labels?: readonly string[]
  index: number
  progress: MotionValue<number>
  onSelect: (next: number) => void
  reduceMotion: boolean
}) {
  return (
    <div data-slot="capability-progress" className="-mx-[3px] flex items-center">
      {Array.from({ length: count }, (_, frameIndex) => (
        <motion.button
          aria-current={frameIndex === index ? "step" : undefined}
          aria-label={
            labels?.[frameIndex] ??
            `Show step ${frameIndex + 1} of ${count}`
          }
          className={cn(
            "-my-2 rounded-full px-[3px] py-2 transition-colors duration-200 ease-entrance",
            actionFocusClassName
          )}
          key={`track-${frameIndex}`}
          onClick={(event) => {
            event.currentTarget.focus({ preventScroll: true })
            onSelect(frameIndex)
          }}
          type="button"
          whileTap={tapPress(reduceMotion)}
        >
          {/* Every track keeps ≥3:1 against the canvas; the current one fills solid ink. */}
          <span
            className={cn(
              "relative block h-[3px] w-8 overflow-hidden rounded-full bg-text-strong-950/40",
              frameIndex === index &&
                "after:absolute after:inset-y-0 after:left-0 after:w-1 after:rounded-full after:bg-text-strong-950"
            )}
          >
            {frameIndex === index ? (
              <motion.span
                className="block h-full w-full origin-left rounded-full bg-text-strong-950"
                style={{ scaleX: progress }}
              />
            ) : frameIndex < index ? (
              <span className="block h-full w-full rounded-full bg-text-strong-950/70" />
            ) : null}
          </span>
        </motion.button>
      ))}
    </div>
  )
}

/**
 * LAP addition: the same rail as labelled tabs, for a showcase whose frames
 * have names. The fill runs under the active tab (MARKETING_SITE_RULES.md →
 * "Stepped / tabbed showcases auto-advance with a progress fill under the
 * active tab"); without a running loop the active tab shows a full bar.
 */
function StageTabRail({
  labels,
  index,
  progress,
  onSelect,
  reduceMotion,
  looping,
}: {
  labels: readonly string[]
  index: number
  progress: MotionValue<number>
  onSelect: (next: number) => void
  reduceMotion: boolean
  looping: boolean
}) {
  return (
    <div data-slot="capability-tabs" className="flex min-w-0 items-center gap-1">
      {labels.map((label, frameIndex) => {
        const active = frameIndex === index
        return (
          <motion.button
            aria-current={active ? "step" : undefined}
            aria-pressed={active}
            className={cn(
              "relative shrink-0 cursor-pointer whitespace-nowrap rounded-12 px-3 pb-2.5 pt-2 text-label-13 transition-colors duration-200 ease-entrance",
              active ? "text-text-strong-950" : "text-text-soft-500 hover:text-text-strong-950",
              actionFocusClassName
            )}
            key={label}
            onClick={(event) => {
              event.currentTarget.focus({ preventScroll: true })
              onSelect(frameIndex)
            }}
            type="button"
            whileTap={tapPress(reduceMotion)}
          >
            {label}
            <span
              aria-hidden="true"
              className={cn(
                "absolute inset-x-3 bottom-1 block h-[2px] overflow-hidden rounded-full",
                active && "bg-text-strong-950/10"
              )}
            >
              {active ? (
                looping ? (
                  <motion.span
                    className="block h-full w-full origin-left rounded-full bg-text-strong-950"
                    style={{ scaleX: progress }}
                  />
                ) : (
                  <span className="block h-full w-full rounded-full bg-text-strong-950" />
                )
              ) : null}
            </span>
          </motion.button>
        )
      })}
    </div>
  )
}

export function CapabilitySequence({
  count,
  initialIndex = 0,
  intervalMs = 2600,
  paused = false,
  manualReducedMotion = false,
  labels,
  rail = "tracks",
  railSlot,
  children,
}: {
  /** `tabs` draws the labelled tab rail; it needs `labels`. */
  rail?: "tracks" | "tabs"
  /**
   * Where the tab rail mounts. The stage hands it a slot outside the product
   * frame, as Offloop's hero does for its view switch (`faceSwitchSlot`).
   */
  railSlot?: HTMLElement | null
  count: number
  initialIndex?: number
  intervalMs?: number
  paused?: boolean
  manualReducedMotion?: boolean
  labels?: readonly string[]
  children: (index: number, reduceMotion: boolean, showStep: (step: number) => void) => ReactNode
}) {
  const host = useRef<HTMLDivElement>(null)
  const visible = useInView(host, { amount: 0.25 })
  const reduceMotion = Boolean(useHydrationSafeReducedMotion())
  const [index, setIndex] = useState(initialIndex)
  const [hovered, setHovered] = useState(false)
  const [focused, setFocused] = useState(false)
  const progress = useMotionValue(0)
  const looping = !reduceMotion && count > 1
  function showStep(step: number) {
    progress.set(0)
    setIndex(step)
  }
  // Resume the same rail and frame after the reader hovers, focuses or scrolls away.
  useEffect(() => {
    if (!looping || !visible || hovered || focused || paused) return
    const playback = animate(progress, 1, {
      duration: ((1 - progress.get()) * intervalMs) / 1000,
      // motion-exception: the progress rail measures elapsed time within a repeating step.
      ease: "linear",
      onComplete: () => {
        progress.set(0)
        setIndex((index + 1) % count)
      },
    })
    return () => playback.stop()
  }, [looping, visible, hovered, focused, paused, progress, intervalMs, count, index])

  return (
    // biome-ignore lint/a11y/noStaticElementInteractions: focus and hover only pause playback; each step is a native button.
    <div
      ref={host}
      className="flex min-w-0 flex-col"
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      onFocusCapture={() => setFocused(true)}
      onBlurCapture={(event) => {
        if (!event.currentTarget.contains(event.relatedTarget)) setFocused(false)
      }}
    >
      {rail === "tabs" && labels && railSlot
        ? createPortal(
            <StageTabRail
              labels={labels}
              index={index}
              progress={progress}
              reduceMotion={reduceMotion}
              looping={looping}
              onSelect={showStep}
            />,
            railSlot
          )
        : null}
      {children(reduceMotion && !manualReducedMotion ? count - 1 : index, reduceMotion, showStep)}
      {rail === "tracks" && (looping || (manualReducedMotion && count > 1)) && (
        <div className="mt-3 flex items-center gap-3">
          <StageProgressRail
            count={count}
            labels={labels}
            index={index}
            progress={progress}
            reduceMotion={reduceMotion}
            onSelect={showStep}
          />
          {labels && (
            <span aria-hidden="true" className="text-label-xs text-text-soft-500">
              {labels[index]}
            </span>
          )}
        </div>
      )}
    </div>
  )
}
