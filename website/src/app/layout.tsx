import './globals.css';
import { RootProvider } from 'fumadocs-ui/provider';
import { Geist, Geist_Mono } from 'next/font/google';
import type { Metadata } from 'next';
import type { ReactNode } from 'react';

const geistSans = Geist({
  subsets: ['latin'],
  variable: '--font-geist-sans',
  display: 'swap',
});

const geistMono = Geist_Mono({
  subsets: ['latin'],
  variable: '--font-geist-mono',
  display: 'swap',
});

export const metadata: Metadata = {
  title: {
    default: 'Local Agent Protocol (LAP) · Coordinate every local coding agent',
    template: '%s · Local Agent Protocol',
  },
  description:
    'Open protocol, layered harness drivers, and pure-Go `agents` CLI for local peer messaging, mid-turn .sock steering, worktree subagents, and cross-harness session search.',
};

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html
      lang="en"
      className={`${geistSans.variable} ${geistMono.variable}`}
      suppressHydrationWarning
    >
      <body className="flex min-h-screen flex-col bg-[#fcfcfb] font-sans text-[#0e121b] antialiased selection:bg-[#26be6d]/20 selection:text-[#0e121b] dark:bg-[#0d0f0e] dark:text-[#f8fafc] dark:selection:bg-[#26be6d]/30 dark:selection:text-white">
        <RootProvider>{children}</RootProvider>
      </body>
    </html>
  );
}
