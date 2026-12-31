// GitHub Actions supplies the repository path; local builds use the default.
const repository = process.env.GITHUB_REPOSITORY || 'mziegle/kurrentdb-adapter';
const [organizationName, projectName] = repository.split('/');

module.exports = {
  title: 'Event Store Adapter',
  tagline: 'Event storage with an extensible interface',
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
      title: 'Event Store Adapter',
      items: [
        { type: 'docSidebar', sidebarId: 'docs', label: 'Documentation', position: 'left' },
        { href: `https://github.com/${repository}`, label: 'GitHub', position: 'right' },
      ],
    },
    footer: { style: 'dark', copyright: 'Event Store Adapter contributors' },
  },
};
