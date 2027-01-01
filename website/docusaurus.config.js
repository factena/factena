// GitHub Actions supplies the repository path; local builds use the default.
const repository = process.env.GITHUB_REPOSITORY || 'factena/factena';
const [organizationName, projectName] = repository.split('/');

module.exports = {
  title: 'Factena',
  tagline: 'Store facts. Derive state.',
  favicon: 'img/factena-icon.svg',
  url: `https://${organizationName}.github.io`,
  baseUrl: process.env.DOCS_BASE_URL || `/${projectName}/`,
  organizationName,
  projectName,
  onBrokenLinks: 'throw',
  presets: [
    ['classic', {
      docs: { routeBasePath: '/', sidebarPath: require.resolve('./sidebars.js') },
      blog: false,
      theme: { customCss: require.resolve('./src/css/custom.css') },
    }],
  ],
  themeConfig: {
    navbar: {
      title: 'Factena',
      logo: { alt: 'Factena', src: 'img/factena-icon.svg' },
      items: [
        { type: 'docSidebar', sidebarId: 'docs', label: 'Documentation', position: 'left' },
        { href: `https://github.com/${repository}`, label: 'GitHub', position: 'right' },
      ],
    },
    footer: { style: 'dark', copyright: 'Factena contributors' },
  },
};
