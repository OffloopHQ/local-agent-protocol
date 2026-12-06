import { DocsLayout } from 'fumadocs-ui/layouts/docs';
import type { ReactNode } from 'react';
import { source } from '@/lib/source';
import { LapLogo } from '@/components/brand';

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <DocsLayout
      tree={source.pageTree}
      tabMode="top"
      nav={{
        title: <LapLogo compact />,
        url: '/',
      }}
      sidebar={{
        defaultOpenLevel: 1,
      }}
      containerProps={{
        className: 'min-w-0 max-w-full overflow-x-clip',
      }}
      githubUrl="https://github.com/OffloopHQ/local-agent-protocol"
    >
      {children}
    </DocsLayout>
  );
}
