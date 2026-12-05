import { DocsLayout } from 'fumadocs-ui/layouts/docs';
import type { ReactNode } from 'react';
import { source } from '@/lib/source';
import { LapLogo } from '@/components/brand';

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <DocsLayout
      tree={source.pageTree}
      nav={{
        title: <LapLogo compact />,
        url: '/',
      }}
      links={[
        { text: 'Home', url: '/' },
        { text: 'Quickstart', url: '/docs/quickstart' },
        { text: 'CLI Reference', url: '/docs/cli' },
      ]}
      githubUrl="https://github.com/OffloopHQ/local-agent-protocol"
    >
      {children}
    </DocsLayout>
  );
}
