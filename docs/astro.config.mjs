import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const version = process.env.DOCS_VERSION ?? 'next';

export default defineConfig({
  site: 'https://painhardcore.github.io',
  base: `/s3anvil/${version}`,
  integrations: [
    starlight({
      title: 's3anvil',
      description: 'Benchmark S3 storage and verify the data it returns.',
      logo: { src: './src/assets/logo.svg' },
      favicon: '/favicon.svg',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/painhardcore/s3anvil' }],
      editLink: { baseUrl: 'https://github.com/painhardcore/s3anvil/edit/master/docs/' },
      customCss: [
        '@fontsource/barlow/400.css',
        '@fontsource/barlow/500.css',
        '@fontsource/barlow/600.css',
        '@fontsource/barlow-semi-condensed/500.css',
        '@fontsource/barlow-semi-condensed/600.css',
        '@fontsource/jetbrains-mono/400.css',
        './src/styles/theme.css',
      ],
      components: { SocialIcons: './src/components/SocialIcons.astro' },
      sidebar: [
        { label: 'Start here', items: ['start/quick-start', 'start/install', 'start/runs'] },
        {
          label: 'Guides',
          items: [
            'guides/compare-servers',
            'guides/find-the-limit',
            'guides/ci',
            'guides/correctness',
            'guides/distributed',
            'guides/replay',
            'guides/from-warp',
            'guides/cosbench',
            'guides/iceberg',
          ],
        },
        {
          label: 'Reference',
          items: [
            'reference/operations',
            'reference/datasets',
            'reference/load',
            'reference/security',
            'reference/scenarios',
            'reference/results',
          ],
        },
        { label: 'Project', items: ['project/benchmarks', 'project/compatibility'] },
      ],
    }),
  ],
});
