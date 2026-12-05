"use client"

// Ported from Offloop frontend/ui/src/components/button-smooth-corners.ts (origin/main). Imports adapted for the LAP website.

import { generateClipPath } from "@lisse/core"
import * as React from "react"

type SmoothCornerOptions = {
  radius: number
  smoothing: number
}

type BorderBoxSize = {
  width: number
  height: number
}

const optionsByElement = new WeakMap<HTMLElement, SmoothCornerOptions>()
let resizeObserver: ResizeObserver | null = null
let observedElementCount = 0

const useIsoLayoutEffect = typeof window === "undefined" ? React.useEffect : React.useLayoutEffect

function readBorderBox(entry: ResizeObserverEntry): BorderBoxSize {
  const rawBorderBox = entry.borderBoxSize as
    | ReadonlyArray<ResizeObserverSize>
    | ResizeObserverSize
    | undefined
  const borderBox = Array.isArray(rawBorderBox) ? rawBorderBox[0] : rawBorderBox
  if (borderBox && borderBox.inlineSize > 0 && borderBox.blockSize > 0) {
    return { width: borderBox.inlineSize, height: borderBox.blockSize }
  }

  const element = entry.target
  if (element instanceof HTMLElement) {
    return { width: element.offsetWidth, height: element.offsetHeight }
  }
  return { width: 0, height: 0 }
}

function applySmoothCorners(entry: ResizeObserverEntry) {
  const element = entry.target
  if (!(element instanceof HTMLElement)) return

  const options = optionsByElement.get(element)
  if (!options) return

  const { width, height } = readBorderBox(entry)
  if (width <= 0 || height <= 0) return
  element.style.clipPath = generateClipPath(width, height, options)
}

function getResizeObserver(): ResizeObserver | null {
  if (typeof ResizeObserver === "undefined") return null
  resizeObserver ??= new ResizeObserver((entries) => {
    for (const entry of entries) applySmoothCorners(entry)
  })
  return resizeObserver
}

export function useButtonSmoothCorners(
  ref: React.RefObject<HTMLElement | null>,
  options: SmoothCornerOptions,
  enabled: boolean
) {
  const { radius, smoothing } = options

  useIsoLayoutEffect(() => {
    const element = ref.current
    if (!element || !enabled) return

    const observer = getResizeObserver()
    if (!observer) {
      const width = element.offsetWidth
      const height = element.offsetHeight
      if (width > 0 && height > 0) {
        element.style.clipPath = generateClipPath(width, height, { radius, smoothing })
      }
      return () => {
        element.style.clipPath = ""
      }
    }

    optionsByElement.set(element, { radius, smoothing })
    observedElementCount += 1
    observer.observe(element, { box: "border-box" })

    return () => {
      observer.unobserve(element)
      optionsByElement.delete(element)
      element.style.clipPath = ""
      observedElementCount -= 1
      if (observedElementCount === 0) {
        observer.disconnect()
        resizeObserver = null
      }
    }
  }, [enabled, radius, ref, smoothing])
}
