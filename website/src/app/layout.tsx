import './globals.css';
import { RootProvider } from 'fumadocs-ui/provider';
import { Instrument_Serif, Inter, JetBrains_Mono } from 'next/font/google';
import localFont from 'next/font/local';
import type { Metadata } from 'next';
import type { ReactNode } from 'react';

const inter = Inter({
  subsets: ['latin'],
  variable: '--font-inter',
  display: 'swap',
});

const jetbrainsMono = JetBrains_Mono({
  subsets: ['latin'],
  variable: '--font-jetbrains-mono',
  display: 'swap',
});

// Google's JetBrains Mono subsets omit arrows and box drawing, so text diagrams fell back to a
// proportional face and lost their columns. This file carries only those ranges from the
// official JetBrains Mono 2.304 variable font (OFL, see src/fonts/JetBrainsMono-OFL.txt).
const jetbrainsMonoDiagram = localFont({
  src: '../fonts/JetBrainsMono-Diagram.woff2',
  weight: '100 800',
  variable: '--font-jetbrains-mono-diagram',
  display: 'swap',
  adjustFontFallback: false,
  declarations: [{ prop: 'unicode-range', value: 'U+2190-21FF, U+2500-25FF' }],
});

// Stand-in for Offloop's licensed Denton Condensed: the next face in its display stack.
const instrumentSerif = Instrument_Serif({
  subsets: ['latin'],
  weight: '400',
  variable: '--font-instrument-serif',
  display: 'swap',
});

export const metadata: Metadata = {
  title: {
    default: 'Local Agent Protocol (LAP) · Coordinate every local coding agent',
    template: '%s · Local Agent Protocol',
  },
  description:
    'One local CLI and open protocol to search sessions, hand off context, run isolated parallel Git worktrees, and orchestrate workflows across Claude Code, Codex, Google Antigravity, OpenCode, and Gemini CLI.',
};

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html
      lang="en"
      className={`${inter.variable} ${jetbrainsMono.variable} ${jetbrainsMonoDiagram.variable} ${instrumentSerif.variable}`}
      suppressHydrationWarning
    >
      <body className="flex min-h-screen flex-col font-sans antialiased">
        <RootProvider>{children}</RootProvider>
      </body>
    </html>
  );
}
