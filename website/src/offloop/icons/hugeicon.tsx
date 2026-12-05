// Ported from Offloop frontend/ui/src/icons/hugeicon.tsx (origin/main). Imports adapted for the LAP website.
import { HugeiconsIcon } from "@hugeicons/react"
import type { Ref, SVGProps } from "react"

export type IconProps = Omit<SVGProps<SVGSVGElement>, "ref"> & {
  size?: number | string
  ref?: Ref<SVGSVGElement>
}

export function createHugeIcon(iconData: unknown, displayName: string) {
  const Icon = ({ strokeWidth, size, ref, ...rest }: IconProps) => (
    <HugeiconsIcon
      ref={ref}
      icon={iconData as never}
      size={typeof size === "number" ? size : undefined}
      strokeWidth={strokeWidth == null ? 1.5 : Number(strokeWidth)}
      {...rest}
    />
  )
  Icon.displayName = displayName
  return Icon
}
