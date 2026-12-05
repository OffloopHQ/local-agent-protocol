// Ported from Offloop frontend/ui/src/components/article-typography.tsx (origin/main). Imports adapted for the LAP website.
import type { HTMLAttributes } from "react"
import { cn } from "./cn"

/** The public Blog reading recipes. Shared with Learn; not the application UI scale. */
export const articleTypography = {
  title:
    "font-[family-name:var(--font-denton)] text-[56px] leading-[1.05] tracking-[-0.01em] text-text-strong-950 [font-variation-settings:'wdth'_350,'wght'_420] max-md:text-[40px] max-md:leading-[1.08]",
  h2: "mt-[74px] scroll-mt-24 text-[21px] font-medium leading-[26px] tracking-[-0.0176em] text-text-strong-950 [&+p]:mt-4 max-md:mt-14 max-md:text-[20px]",
  h3: "mt-[46px] scroll-mt-24 text-[19px] font-medium leading-[27px] tracking-[-0.0158em] text-text-strong-950 [&+p]:mt-4 max-md:text-[18px]",
  paragraph: "mt-8 text-paragraph-17 leading-[26px] text-text-sub-600",
  link: "text-text-strong-950 underline decoration-text-strong-950/35 underline-offset-[0.18em] transition-colors hover:decoration-text-strong-950",
  item: "relative pb-1.5 ps-4 text-paragraph-17 leading-[26px] text-text-sub-600 before:absolute before:start-0 before:top-[12.5px] before:size-1 before:rounded-full before:bg-current [ol_&]:ps-0 [ol_&]:before:hidden",
  reading: "font-normal [font-feature-settings:normal] [font-optical-sizing:none]",
} as const

export function ArticleTitle({ className, ...props }: HTMLAttributes<HTMLHeadingElement>) {
  return <h1 {...props} className={cn(articleTypography.title, className)} />
}
export function ArticleHeading({ className, ...props }: HTMLAttributes<HTMLHeadingElement>) {
  return <h2 {...props} className={cn(articleTypography.h2, className)} />
}
export function ArticleSubheading({ className, ...props }: HTMLAttributes<HTMLHeadingElement>) {
  return <h3 {...props} className={cn(articleTypography.h3, className)} />
}
export function ArticleParagraph({ className, ...props }: HTMLAttributes<HTMLParagraphElement>) {
  return <p {...props} className={cn(articleTypography.paragraph, className)} />
}
