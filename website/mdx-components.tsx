import defaultMdxComponents from 'fumadocs-ui/mdx';
import { Step, Steps } from 'fumadocs-ui/components/steps';
import { Tab, Tabs } from 'fumadocs-ui/components/tabs';
import { Accordion, Accordions } from 'fumadocs-ui/components/accordion';
import { Heading } from 'fumadocs-ui/components/heading';
import type { MDXComponents } from 'mdx/types';
import type { ComponentProps } from 'react';
import { articleTypography } from '@/offloop/article-typography';
import { cn } from '@/offloop/cn';

export function getMDXComponents(components?: MDXComponents): MDXComponents {
  return {
    ...defaultMdxComponents,
    // Headings and links take Offloop's article recipes (src/offloop/article-typography.tsx).
    h2: (props: ComponentProps<'h2'>) => (
      <Heading as="h2" {...props} className={cn(articleTypography.h2, props.className)} />
    ),
    h3: (props: ComponentProps<'h3'>) => (
      <Heading as="h3" {...props} className={cn(articleTypography.h3, props.className)} />
    ),
    Step,
    Steps,
    Tab,
    Tabs,
    Accordion,
    Accordions,
    ...components,
  };
}
