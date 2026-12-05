"use client"

// Ported from Offloop frontend/ui/src/components/button.tsx (origin/main). Imports adapted for the LAP website; the heatgrid Loader (which needs the workspace gradient runtime) is replaced by a plain spinner.

// Product Button — single source of truth for app button visuals.
//
// Two orthogonal axes:
//   variant  primary | secondary | tertiary | ghost | elevated | floating  (emphasis / fill)
//   danger   boolean                                    (semantic recolor → red)
// `floating` is the elevated, opaque-on-hover chip for controls that sit over
// content (e.g. a code-block copy button) — see its compound-variant note below.
// plus size (3xs..2xl), shape (default | pill), radius (size | compact), iconOnly,
// and an optional determinate progress fill for long-running primary actions.
//
// Corner radius is COMPONENT-OWNED and scales with `size` (aligned to
// `select.tsx` — a Button and a Select of the same height share a radius). It
// is NOT overridable: caller `rounded-*` utilities in `className` are stripped;
// a pill is `shape="pill"` (a circle is `iconOnly` + `shape="pill"`).
// Default-shape buttons additionally get a true Figma/iOS squircle (the
// arc-with-shoulders curve, NOT a superellipse) via the Button-owned shared
// ResizeObserver, which clips the element with a resize-tracked `clip-path`.
// Keyboard focus uses a distinct fill inside the existing shape. Ordinary
// interaction never adds an outline, ring, or focus shadow.
//
// There is no `mode`, no `neutral/error/control/chip/outline/danger*` variant,
// and no legacy size alias. Compact chat surfaces (composer / topbar) live in
// `components/chat/chat-control-buttons.tsx`, not here.

import { Slot } from "@radix-ui/react-slot"
import * as React from "react"
import { cn } from "./cn"
import type { PolymorphicComponentProps } from "./polymorphic"
import { recursiveCloneChildren } from "./recursive-clone-children"
import { tv, type VariantProps } from "./tv"
import { useButtonSmoothCorners } from "./button-smooth-corners"

const BUTTON_ROOT_NAME = "ButtonRoot"
const BUTTON_ICON_NAME = "ButtonIcon"

// Figma corner-smoothing amount (0.6 == the "60%" iOS/Figma default).
const SQUIRCLE_SMOOTHING = 0.6
// Per-size radius in px, mirroring the `rounded-*` utilities in the tv slots
// below so the squircle clip matches the pre-hydration CSS rounded fallback.
const SIZE_RADIUS: Record<ButtonSize, number> = {
  "3xs": 12,
  "2xs": 10,
  xs: 12,
  sm: 12,
  md: 16,
  lg: 20,
  xl: 16,
  "2xl": 24,
}

/** Merge multiple refs onto one node, running a callback ref's own cleanup. */
function composeRefs<T>(...refs: Array<React.Ref<T> | undefined>): React.RefCallback<T> {
  return (node) => {
    const detach = refs.map((ref) => {
      if (!ref) return undefined
      if (typeof ref === "function") {
        const cleanup = ref(node)
        return typeof cleanup === "function" ? cleanup : () => ref(null)
      }
      ;(ref as React.MutableRefObject<T | null>).current = node
      return () => {
        ;(ref as React.MutableRefObject<T | null>).current = null
      }
    })
    return () => {
      for (const run of detach) run?.()
    }
  }
}

// Radius per size lives in the tv size slots below ("just under half height",
// from the shared --radius-* scale, same family as select.tsx) so direct
// `buttonVariants().root()` consumers keep a radius. On a real <Button> the
// radius stays component-owned: ButtonRoot strips any caller `rounded-*` before
// merging, and `shape="pill"` overrides with `rounded-full`.

/** Strip any caller-supplied radius utilities so radius stays component-owned. */
function stripRadiusClasses(className?: string): string | undefined {
  if (!className) return undefined
  const kept = className
    .split(/\s+/)
    .filter((token) => token && !/(?:^|:)rounded(?:-|$)/.test(token))
  return kept.length ? kept.join(" ") : undefined
}

// Ghost has no surface at rest, so disabled keeps it transparent: only the
// label dims to text-disabled-300. The base disabled face (bg-weak-50) is the
// inset rung — a near-black slab in dark — and would give a ghost a fill it
// never has, e.g. a grey pill behind a text action on a dark takeover field.
const GHOST_DISABLED_SURFACE =
  "disabled:bg-transparent [&[aria-disabled=true]:where(:not([data-loading]))]:bg-transparent"

export const buttonVariants = tv({
  slots: {
    root: [
      // base
      "group relative inline-flex min-w-0 cursor-pointer items-center justify-center whitespace-nowrap outline-none",
      "transition duration-100 ease-entrance",
      "[&>svg]:pointer-events-none [&>svg]:shrink-0",
      // Focus fills outrank hover/open/selected, including asChild links. Disabled
      // hosts keep their disabled appearance even if they retain DOM focus.
      "focus:outline-none forced-colors:focus-visible:outline-solid forced-colors:focus-visible:outline-2 forced-colors:focus-visible:outline-offset-[-2px] forced-colors:focus-visible:outline-[Highlight]",
      // disabled
      "disabled:pointer-events-none disabled:cursor-not-allowed disabled:bg-bg-weak-50 disabled:text-text-disabled-300 disabled:ring-transparent",
      // The loading gate sits in `:where`, so the rule keeps the weight of a
      // plain `aria-disabled:` utility; a caller override needs that variant
      // plus `!` or the same arbitrary selector to win.
      "aria-disabled:pointer-events-none [&[aria-disabled=true]:where(:not([data-loading]))]:bg-bg-weak-50 [&[aria-disabled=true]:where(:not([data-loading]))]:text-text-disabled-300 [&[aria-disabled=true]:where(:not([data-loading]))]:ring-transparent",
      // Loading is a running action, not an unavailable one: the variant keeps
      // its face and foreground, and the Button-owned neutral Loader inherits
      // that foreground — on-inverse on the primary fill (white in light,
      // near-black in dark), white on danger, the label's grey on a light one. The disabled fill here turned a white primary into a near-black
      // pill in dark mode with a loader at 70% of the disabled text.
      "data-[loading]:pointer-events-none",
      // Determinate progress is component-owned chrome. The neutral surface is
      // filled from the inline start by a strong overlay; difference-blended direct
      // children remain readable across both halves of the button.
      "data-[progress]:isolate data-[progress]:overflow-hidden data-[progress]:!bg-bg-weak-50 data-[progress]:!text-static-white",
      "data-[progress]:[&>*:not([data-slot=button-progress])]:z-[1] data-[progress]:[&>*:not([data-slot=button-progress])]:mix-blend-difference",
    ],
    icon: ["flex shrink-0 items-center justify-center"],
  },
  variants: {
    variant: {
      primary: {},
      secondary: {},
      elevated: {},
      tertiary: {},
      ghost: {},
      floating: {},
    },
    danger: {
      true: {},
      false: {},
    },
    size: {
      "3xs": {
        root: "h-5 gap-1 rounded-12 px-2.5 text-label-sm [&>svg:not([class*='size-'])]:size-4",
        icon: "size-4",
      },
      "2xs": {
        root: "h-7 gap-2 rounded-10 px-2 text-label-sm [&>svg:not([class*='size-'])]:size-3.5",
        icon: "size-3.5",
      },
      xs: {
        // Figma 289:19899 — 32px 按钮：radius 12 / icon↔label gap 4 / 图标 14px。
        root: "h-8 gap-1 rounded-12 px-2.5 text-label-sm [&>svg:not([class*='size-'])]:size-3.5",
        icon: "size-3.5",
      },
      sm: {
        root: "h-9 gap-3 rounded-12 px-3 text-label-sm [&>svg:not([class*='size-'])]:size-[18px]",
        icon: "size-[18px]",
      },
      md: {
        root: "h-10 gap-3 rounded-16 px-3.5 text-label-sm [&>svg:not([class*='size-'])]:size-5",
        icon: "size-5",
      },
      lg: {
        root: "h-11 gap-3 rounded-20 px-4 text-label-sm [&>svg:not([class*='size-'])]:size-5",
        icon: "size-5",
      },
      // Full-width primary actions on the auth split-layout pages (login,
      // account suspension, invite code, email verification, password reset,
      // Workspace join). Keeps those pages' shipped 16px corner and md's 14px
      // inline padding rather than continuing lg's 20 / 16: the bare
      // ResultStage column is 192px, and wider padding would truncate long
      // locale labels sooner (the ladder is not monotonic anyway: 2xs is 10
      // under 3xs/xs 12).
      xl: {
        root: "h-12 gap-3 rounded-16 px-3.5 text-label-15 [&>svg:not([class*='size-'])]:size-5",
        icon: "size-5",
      },
      "2xl": {
        root: "h-14 gap-3 rounded-24 px-8 text-label-17 [&>svg:not([class*='size-'])]:size-6",
        icon: "size-6",
      },
    },
    iconOnly: {
      true: {
        root: "aspect-square gap-0 px-0 [&>svg]:mx-0",
        icon: "mx-0",
      },
      false: {},
    },
    layout: {
      default: {},
      // Shared sidebar action geometry.
      sidebar: {
        root: "w-full justify-start gap-2 font-sidebar text-label-13",
      },
      channelSidebar: {
        root: "w-full justify-start gap-2 px-3 font-sidebar text-label-13 leading-5",
      },
      sidebarTextAction: {
        root: "h-8.5 w-full justify-start font-sidebar text-label-13 text-text-placeholder",
      },
      sectionDisclosure: {
        root: "text-label-xs font-medium",
      },
      inlineDisclosure: {},
    },
  },
  compoundVariants: [
    //#region variant=primary (solid)
    {
      variant: "primary",
      danger: false,
      class: {
        root: [
          "bg-bg-strong-950 text-text-on-inverse",
          // `bg-surface-800` is undefined in this app's tokens; derive a
          // perceptible shade from strong-950 that adapts across light/dark.
          "hover:bg-[color-mix(in_oklab,var(--sem-bg-strong-950),var(--sem-bg-white-0)_14%)]",
          "data-[pressed]:bg-[color-mix(in_oklab,var(--sem-bg-strong-950),var(--sem-bg-white-0)_14%)]",
          "data-[state=open]:bg-[color-mix(in_oklab,var(--sem-bg-strong-950),var(--sem-bg-white-0)_14%)]",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-[color-mix(in_oklab,var(--sem-bg-strong-950),var(--sem-bg-white-0)_28%)]",
        ],
      },
    },
    {
      variant: "primary",
      danger: true,
      class: {
        root: [
          "bg-danger-action text-danger-action-fg",
          "hover:bg-danger-action-hover",
          "data-[pressed]:bg-danger-action-hover data-[state=open]:bg-danger-action-hover aria-[pressed=true]:bg-danger-action-hover data-[selected]:bg-danger-action-hover",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-[color-mix(in_oklab,var(--color-danger-action),black_14%)]",
        ],
      },
    },
    //#endregion

    //#region variant=secondary (outline)
    {
      variant: ["secondary", "elevated"],
      danger: false,
      class: {
        root: [
          "bg-bg-white-0 text-text-sub-600 shadow-regular-xs ring-1 ring-inset ring-stroke-soft-200",
          // Hover/press fill is the transparent neutral state overlay (--sem-state-press)
          // so it composites over ANY surface — an opaque bg-weak-50 collides with
          // weak-50 panels (e.g. bg-workspace-panel-soft) and the button dissolves.
          "hover:bg-state-press hover:text-text-strong-950 hover:shadow-none hover:ring-transparent",
          "data-[pressed]:bg-state-press data-[pressed]:text-text-strong-950 data-[state=open]:bg-state-press data-[state=open]:text-text-strong-950 aria-[pressed=true]:bg-state-press data-[selected]:bg-state-press data-[selected]:text-text-strong-950",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-bg-soft-200 focus-visible:text-text-strong-950",
        ],
      },
    },
    {
      variant: ["secondary", "elevated"],
      danger: true,
      class: {
        root: [
          "bg-bg-white-0 text-danger shadow-regular-xs ring-1 ring-inset ring-danger",
          "hover:bg-danger/10 hover:ring-transparent",
          "data-[pressed]:bg-danger/10 data-[state=open]:bg-danger/10 aria-[pressed=true]:bg-danger/10 data-[selected]:bg-danger/10",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-danger/20",
        ],
      },
    },
    //#endregion

    // Borderless light elevation shares secondary's interaction states.
    // Static borders stay transparent; keyboard focus changes only the fill.
    {
      variant: "elevated",
      class: { root: "ring-transparent" },
    },

    //#region variant=tertiary (soft)
    {
      variant: "tertiary",
      danger: false,
      class: {
        root: [
          // Rest fill is the transparent neutral overlay (--sem-state-press), not an
          // opaque bg-weak-50 — the latter vanishes on weak-50 surfaces (soft panels).
          // Hover still lifts to the surface (bg-white-0, theme-aware) with a
          // shadow and hairline, so the lift stays visible on white cards too.
          "bg-state-press text-text-sub-600 ring-1 ring-inset ring-transparent",
          "hover:bg-bg-white-0 hover:text-text-strong-950 hover:shadow-regular-xs hover:ring-stroke-soft-200",
          "data-[pressed]:bg-bg-white-0 data-[pressed]:text-text-strong-950 data-[state=open]:bg-bg-white-0 data-[state=open]:text-text-strong-950 aria-[pressed=true]:bg-bg-white-0 data-[selected]:bg-bg-white-0 data-[selected]:text-text-strong-950",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-bg-soft-200 focus-visible:text-text-strong-950",
        ],
      },
    },
    {
      variant: "tertiary",
      danger: true,
      class: {
        root: [
          "bg-danger/10 text-danger ring-1 ring-inset ring-transparent",
          "hover:bg-bg-white-0 hover:ring-danger",
          "data-[pressed]:bg-bg-white-0 data-[state=open]:bg-bg-white-0 aria-[pressed=true]:bg-bg-white-0 data-[selected]:bg-bg-white-0",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-danger/20",
        ],
      },
    },
    //#endregion

    //#region variant=ghost (transparent)
    {
      variant: "ghost",
      danger: false,
      class: {
        root: [
          "bg-transparent text-text-sub-600 ring-1 ring-inset ring-transparent",
          GHOST_DISABLED_SURFACE,
          // Transparent neutral state overlay so hover composites over any surface.
          "hover:bg-state-press hover:text-text-strong-950",
          "data-[pressed]:bg-state-press data-[pressed]:text-text-strong-950 data-[state=open]:bg-state-press data-[state=open]:text-text-strong-950 aria-[pressed=true]:bg-state-press data-[selected]:bg-state-press data-[selected]:text-text-strong-950",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-bg-soft-200 focus-visible:text-text-strong-950",
        ],
      },
    },
    {
      variant: "ghost",
      danger: true,
      class: {
        root: [
          "bg-transparent text-danger ring-1 ring-inset ring-transparent",
          GHOST_DISABLED_SURFACE,
          "hover:bg-danger/10",
          "data-[pressed]:bg-danger/10 data-[state=open]:bg-danger/10 aria-[pressed=true]:bg-danger/10 data-[selected]:bg-danger/10",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-danger/20",
        ],
      },
    },
    //#endregion

    //#region variant=floating (elevated, opaque on hover)
    // Like `secondary` (white fill + hairline ring) but built to sit OVER
    // content: it carries a float shadow and its hover/press fills stay OPAQUE
    // so the surface it floats above never shows through — e.g. a code-block
    // copy button that is revealed on hover and must not let the code read
    // through it. Keep the ring + shadow on all states so it always reads as
    // elevated.
    //
    // Hover is the SAME `state-press` lift every other neutral variant uses,
    // but painted on a `before:` overlay ABOVE the opaque `bg-overlay-face` fill
    // instead of replacing it — `hover:bg-state-press` alone is 5-10% alpha
    // and lets the content underneath read through (regressed that way in
    // 0ee2efa0c). The overlay keeps the chip opaque, inherits state-press's
    // per-mode direction, and still fades (`transition-colors`; a
    // background-image gradient would not — Chromium doesn't interpolate
    // gradients). The opaque neighbours don't work: `bg-weak-50` sits BELOW
    // `bg-white-0` in dark (dark-mode-system.md §3.3) and `bg-soft-200` (the
    // previous hover) is the mid-FILL rung, ~2× the family's hover step.
    // Press uses the same state overlay so every interaction keeps this opaque face.
    // Focus changes the opaque base and clears the overlay; an opaque ::before
    // would paint over the label and icon.
    {
      variant: "floating",
      danger: false,
      class: {
        root: [
          "bg-overlay-face text-text-sub-600 shadow-float ring-1 ring-inset ring-overlay-edge",
          "before:pointer-events-none before:absolute before:inset-0 before:rounded-[inherit] before:bg-transparent before:transition-colors before:duration-100 before:ease-entrance",
          "hover:before:bg-state-press hover:text-text-strong-950",
          "data-[pressed]:before:bg-state-press data-[pressed]:text-text-strong-950 data-[state=open]:before:bg-state-press data-[state=open]:text-text-strong-950 aria-[pressed=true]:before:bg-state-press data-[selected]:before:bg-state-press data-[selected]:text-text-strong-950",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-bg-soft-200 [&:focus-visible:not(:disabled):not([aria-disabled=true])]:before:bg-transparent focus-visible:text-text-strong-950",
        ],
      },
    },
    {
      variant: "floating",
      danger: true,
      class: {
        root: [
          "bg-overlay-face text-danger shadow-float ring-1 ring-inset ring-danger",
          "before:pointer-events-none before:absolute before:inset-0 before:rounded-[inherit] before:bg-transparent before:transition-colors before:duration-100 before:ease-entrance",
          "hover:before:bg-danger/10",
          "data-[pressed]:before:bg-danger/10 data-[state=open]:before:bg-danger/10 aria-[pressed=true]:before:bg-danger/10 data-[selected]:before:bg-danger/10",
          "[&:focus-visible:not(:disabled):not([aria-disabled=true])]:bg-[color-mix(in_oklab,var(--color-danger)_20%,var(--color-overlay-face))] [&:focus-visible:not(:disabled):not([aria-disabled=true])]:before:bg-transparent",
        ],
      },
    },
    //#endregion
    {
      variant: "ghost",
      danger: false,
      layout: "sidebar",
      class: { root: "text-(--button-layout-label-color)" },
    },
    {
      variant: "ghost",
      danger: false,
      layout: "channelSidebar",
      class: { root: "text-text-sub-600" },
    },
    {
      variant: "ghost",
      danger: false,
      layout: "sidebarTextAction",
      class: { root: "text-text-placeholder hover:bg-transparent hover:text-text-strong-950" },
    },
    {
      variant: "ghost",
      danger: false,
      layout: "inlineDisclosure",
      class: {
        root: "hover:bg-transparent hover:text-text-sub-600 [&>svg]:opacity-60 [&>svg]:transition-opacity [&>svg]:duration-100 hover:[&>svg]:opacity-100 focus-visible:[&>svg]:opacity-100",
      },
    },
  ],
  defaultVariants: {
    variant: "primary",
    danger: false,
    size: "md",
    iconOnly: false,
    layout: "default",
  },
})

type ButtonShape = "default" | "pill"
type ButtonRadius = "size" | "compact"
type ButtonSize = NonNullable<VariantProps<typeof buttonVariants>["size"]>
type ButtonSharedProps = Pick<
  VariantProps<typeof buttonVariants>,
  "variant" | "danger" | "size" | "iconOnly" | "layout"
>

type ButtonRootProps = ButtonSharedProps &
  React.ButtonHTMLAttributes<HTMLButtonElement> & {
    asChild?: boolean
    shape?: ButtonShape
    radius?: ButtonRadius
    loading?: boolean
    /** A determinate 0-100 fill rendered behind the button content. */
    progress?: number
    selected?: boolean
    ref?: React.Ref<HTMLButtonElement>
  }

const ButtonRoot = ({
  children,
  variant,
  danger,
  size,
  shape = "default",
  radius = "size",
  iconOnly,
  layout,
  asChild,
  className,
  type,
  disabled,
  "aria-disabled": ariaDisabled,
  loading,
  progress,
  selected,
  ref,
  ...rest
}: ButtonRootProps) => {
  const uniqueId = React.useId()
  const Component = asChild ? Slot : "button"
  const { root } = buttonVariants({ variant, danger, size, iconOnly, layout })
  const isDisabled = disabled || loading
  // Only an explicit `disabled` on the native host writes native disabled.
  // Pending (`loading`) and every asChild lock stay focusable with
  // aria-disabled: a native disabled host would drop a focused control's
  // focus to the page mid-action.
  const nativeDisabled = !asChild && Boolean(disabled) && !loading
  const guardsActivation = isDisabled && !nativeDisabled
  const normalizedProgress =
    progress === undefined || !Number.isFinite(progress)
      ? undefined
      : Math.min(100, Math.max(0, progress))

  // Size radius comes from the tv slot; compact keeps taller buttons at the
  // shared medium 16px corner, while pill remains fully round. Either way the
  // caller cannot set radius (their `rounded-*` is stripped below).
  const radiusClass =
    shape === "pill" ? "rounded-full" : radius === "compact" ? "rounded-16" : undefined

  // Elevated controls use the CSS radius: clipping the root would erase their
  // defining outset shadow. Other variants retain the existing squircle.
  // True Figma/iOS squircle via clip-path, kept in sync with the element's box
  // by one shared ResizeObserver. The observer entry supplies border-box size,
  // avoiding the per-button synchronous getComputedStyle used by @lisse/react.
  // The size radius mirrors the tv `rounded-*` slot so the clip matches the CSS
  // fallback shown before observation.
  const smoothRef = React.useRef<HTMLButtonElement>(null)
  useButtonSmoothCorners(
    smoothRef,
    {
      radius: radius === "compact" ? 16 : SIZE_RADIUS[size ?? "md"],
      smoothing: SQUIRCLE_SMOOTHING,
    },
    shape !== "pill" && variant !== "elevated"
  )

  const sharedProps: ButtonSharedProps = { variant, danger, size, iconOnly, layout }

  const extendedChildren = recursiveCloneChildren(
    children as React.ReactElement[],
    sharedProps,
    [BUTTON_ICON_NAME],
    uniqueId,
    asChild
  )

  // Text label stays single-line and truncates with an ellipsis when the button
  // is width-constrained (icons keep their fixed size). Unconstrained buttons
  // still grow to fit their content — we never impose a max width. Skipped for
  // asChild (Slot requires a single child that owns its own content).
  const content = asChild
    ? extendedChildren
    : React.Children.map(extendedChildren, (child) =>
        typeof child === "string" || typeof child === "number" ? (
          <span className="min-w-0 truncate">{child}</span>
        ) : (
          child
        )
      )

  // Slot composes child handlers first. Replace capture handlers while locked
  // so neither child/root callbacks nor the host's default activation (link
  // navigation, form submission) run first.
  // A locked popup trigger (Radix DropdownMenu/Popover pass aria-haspopup through the
  // Slot) must not open on ArrowDown/ArrowUp either; other arrows keep roving.
  const opensPopup = (props: { "aria-haspopup"?: unknown }) =>
    props["aria-haspopup"] !== undefined &&
    props["aria-haspopup"] !== false &&
    props["aria-haspopup"] !== "false"
  const guardDisabledKeyActivation =
    (handler?: React.KeyboardEventHandler, popup = false) =>
    (event: React.KeyboardEvent) => {
      if (
        event.key === "Enter" ||
        event.key === " " ||
        (popup && (event.key === "ArrowDown" || event.key === "ArrowUp"))
      ) {
        event.preventDefault()
        event.stopPropagation()
      } else {
        handler?.(event)
      }
    }
  const disabledSlotProps = guardsActivation
    ? {
        "aria-disabled": true as const,
        onClickCapture: (event: React.MouseEvent) => {
          event.preventDefault()
          event.stopPropagation()
        },
        onKeyDownCapture: guardDisabledKeyActivation(rest.onKeyDownCapture, opensPopup(rest)),
        onKeyUpCapture: guardDisabledKeyActivation(rest.onKeyUpCapture, opensPopup(rest)),
      }
    : undefined
  const slotContent =
    asChild && disabledSlotProps && React.isValidElement<React.HTMLAttributes<HTMLElement>>(content)
      ? React.cloneElement(content, {
          ...disabledSlotProps,
          onKeyDownCapture: guardDisabledKeyActivation(
            content.props.onKeyDownCapture,
            opensPopup(rest) || opensPopup(content.props)
          ),
          onKeyUpCapture: guardDisabledKeyActivation(
            content.props.onKeyUpCapture,
            opensPopup(rest) || opensPopup(content.props)
          ),
        })
      : content

  // Pending keeps the label in layout (and in the accessible name) while the
  // component-owned loader covers it, so the button never changes width.
  const showsLoader = Boolean(loading) && normalizedProgress === undefined && !asChild
  const renderedContent = asChild ? (
    slotContent
  ) : (
    <>
      {showsLoader ? (
        <span
          aria-hidden="true"
          className="pointer-events-none absolute inset-0 flex items-center justify-center"
          data-slot="button-loader"
        >
          <span className="size-4 animate-spin rounded-full border-2 border-current border-t-transparent opacity-70" />
        </span>
      ) : null}
      {normalizedProgress !== undefined ? (
        <span
          aria-hidden="true"
          className="pointer-events-none absolute inset-y-0 start-0 z-0 bg-bg-strong-950 transition-[width] duration-500 ease-entrance"
          data-slot="button-progress"
          style={{ width: `${normalizedProgress}%` }}
        />
      ) : null}
      {content}
    </>
  )

  return (
    <Component
      {...rest}
      {...disabledSlotProps}
      // Pills stay true pills: don't attach the squircle ref so no clip is applied.
      ref={shape === "pill" ? ref : composeRefs(ref, smoothRef)}
      // Radius is component-owned: caller radius utilities are stripped and the
      // component emits exactly one size- (or shape-) derived radius.
      className={cn(
        root({ class: stripRadiusClasses(className) }),
        radiusClass,
        showsLoader && "[&>*:not([data-slot=button-loader])]:opacity-0"
      )}
      // Only a host that shows the loader is drawn as loading; a locked asChild
      // host keeps the disabled look (the bg-weak-50 face, or a ghost's dimmed
      // label) as its one visible cue.
      data-loading={showsLoader ? "" : undefined}
      aria-busy={loading ? true : rest["aria-busy"]}
      data-progress={normalizedProgress !== undefined ? "" : undefined}
      data-selected={selected ? "" : undefined}
      data-slot="button"
      // The resolved variant, so a surface that re-tones Button tokens can tell
      // a ghost (no face) from the variants that paint one.
      data-variant={variant ?? buttonVariants.defaultVariants.variant}
      aria-disabled={guardsActivation ? true : ariaDisabled}
      disabled={!asChild ? nativeDisabled : undefined}
      type={!asChild ? (type ?? "button") : undefined}
    >
      {renderedContent}
    </Component>
  )
}
ButtonRoot.displayName = BUTTON_ROOT_NAME

function ButtonIcon<T extends React.ElementType>({
  variant,
  danger,
  size,
  iconOnly,
  layout,
  as,
  className,
  ...rest
}: PolymorphicComponentProps<T, ButtonSharedProps>) {
  const Component = as || "div"
  const { icon } = buttonVariants({ variant, danger, size, iconOnly, layout })

  return <Component {...rest} data-slot="icon" className={icon({ class: className })} />
}
ButtonIcon.displayName = BUTTON_ICON_NAME

// AlignUI-style exports
export { ButtonRoot as Root, ButtonIcon as Icon }
// Convenience aliases used throughout the codebase
export { ButtonRoot as Button }
export { buttonVariants as buttonStyles }
export type {
  ButtonRootProps,
  ButtonRootProps as ButtonProps,
  ButtonRadius,
  ButtonSharedProps,
  ButtonShape,
  ButtonSize,
}
