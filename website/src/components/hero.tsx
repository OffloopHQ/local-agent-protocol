'use client';

import { useState } from 'react';
import { CapabilitySequence } from '@/offloop/capability-sequence';
import { cn } from '@/offloop/cn';
import { DISPLAY_HEADING_CLASS, PAGE_INSET_X_CLASS } from '@/offloop/site-tokens';
import { SitePill } from './site-chrome';
import { stageTabs, TerminalFrame } from './terminal-stage';

const STAGE_LABELS = stageTabs.map((tab) => tab.label);

/**
 * The first screen, composed as Offloop's `WorkspaceDualityHero`
 * (frontend/src/pages/public/website/workspace-duality-hero.tsx): the headline
 * with the page's action under it on the left, the supporting line on the
 * right on the headline's last line, and the product stage under both. The
 * stage's selector sits at the far end of the action's row, outside the
 * product frame, as the For Humans / For Agents switch does there.
 */
export function Hero() {
  // The stage portals its tab rail here (Offloop's `faceSwitchSlot`).
  const [railSlot, setRailSlot] = useState<HTMLDivElement | null>(null);
  const riseClass = 'animate-nw-hero-rise motion-reduce:animate-none';

  return (
    <section className="mx-auto w-full max-w-[1440px]">
      <div
        className={cn(
          'mx-auto grid max-w-[1280px] grid-cols-1 items-start gap-y-5 pb-[46px] pt-[72px] sm:pt-[106px] lg:grid-cols-[minmax(0,1fr)_331px] lg:gap-x-12 lg:gap-y-8',
          PAGE_INSET_X_CLASS
        )}
      >
        <div className={cn('max-lg:mb-3 lg:col-start-1 lg:row-start-1', riseClass)}>
          <h1
            className={cn(
              DISPLAY_HEADING_CLASS,
              'max-w-[620px] text-balance text-marketing-display-section max-sm:text-[44px] max-sm:leading-[1.1] max-sm:tracking-[0px]'
            )}
          >
            Coordinate every local coding agent.
          </h1>
        </div>
        <p
          className={cn(
            'max-w-[331px] text-paragraph-sm text-text-soft-400 lg:col-start-2 lg:row-start-1 lg:self-end lg:pb-1 lg:text-end',
            riseClass,
            '[animation-delay:80ms]'
          )}
        >
          One local MCP server and CLI to search, hand off, and run Claude Code, Codex, Antigravity,
          OpenCode, and Gemini sessions on your machine.
        </p>
        <div
          className={cn(
            'flex flex-wrap items-center gap-x-3 gap-y-6 sm:gap-x-6 sm:gap-y-4 lg:col-span-2 lg:row-start-2',
            riseClass,
            '[animation-delay:160ms]'
          )}
        >
          <SitePill href="/docs/quickstart">Connect via MCP</SitePill>
          <SitePill href="/docs/mcp" variant="soft">
            MCP tools
          </SitePill>
          <div
            ref={setRailSlot}
            className="no-scrollbar -mx-3 flex h-9 min-w-0 flex-1 items-center overflow-x-auto max-sm:basis-full sm:mx-0 sm:justify-end"
          />
        </div>
      </div>

      <div className={cn('mx-auto max-w-[1280px] pb-10 sm:pb-16', PAGE_INSET_X_CLASS)}>
        <CapabilitySequence
          count={stageTabs.length}
          intervalMs={5200}
          labels={STAGE_LABELS}
          rail="tabs"
          railSlot={railSlot}
          manualReducedMotion
        >
          {(index, reduceMotion) => (
            <div className="rounded-28 bg-text-strong-950/[0.04] p-2 sm:p-8 lg:px-24 lg:py-16">
              <p className="px-2 pb-3 pt-2 text-paragraph-sm text-text-soft-500 sm:px-0 sm:pb-6 sm:pt-0 lg:min-h-11">
                {stageTabs[index]?.summary}
              </p>
              <TerminalFrame index={index} animate={!reduceMotion} />
            </div>
          )}
        </CapabilitySequence>
      </div>
    </section>
  );
}
