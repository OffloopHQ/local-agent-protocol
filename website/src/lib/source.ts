import { docs } from '@/.source';
import { loader } from 'fumadocs-core/source';

const rawSource = docs.toFumadocsSource();
const rawFiles: unknown = rawSource.files;
const files = typeof rawFiles === 'function' ? (rawFiles as () => unknown[])() : rawFiles;

export const source = loader({
  baseUrl: '/docs',
  source: { files } as unknown as typeof rawSource,
});
