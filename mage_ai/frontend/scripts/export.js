const { execFileSync, spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const {
  cpSync, existsSync, readdirSync, readFileSync, rmSync, writeFileSync,
} = require('node:fs');
const path = require('node:path');
const { pathToFileURL } = require('node:url');

// Files that do not change the build: tests, docs, Storybook. Keep in step with
// mage_ai/tests/server/test_frontend_builds.py, which checks both builds against the sources.
const NOT_BUILT = [/^tests\//, /\.md$/, /^playwright[^/]*$/, /^\.storybook\//, /\.stories\.tsx?$/];

// Folders of dependencies, builds and test output, which git ignores.
const NOT_SOURCES = new Set([
  'node_modules', '.next', 'out', 'storybook-static', 'playwright-report', 'test-results', '.git',
]);

// Every file under dir but those folders, as paths relative to root.
function walk(root, dir = root) {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      return NOT_SOURCES.has(entry.name) ? [] : walk(root, full);
    }
    return entry.isFile() ? [path.relative(root, full).split(path.sep).join('/')] : [];
  });
}

// The source files: git's list (tracked, and untracked ones it does not ignore), or with no
// git or no repository, as in the image's build stage, the files outside those folders.
// The image's build stopped with "spawnSync git ENOENT" (I-620).
function sourceFiles(root) {
  try {
    return execFileSync(
      'git',
      ['ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', '.'],
      { cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] },
    ).split('\0');
  } catch {
    return walk(root);
  }
}

// A digest of the sources the build comes from: sha256 over "path\0sha256(content)\n" for
// each file, sorted by path.
function sourceDigest(root) {
  const files = sourceFiles(root)
    .filter(file => file && !NOT_BUILT.some(pattern => pattern.test(file))
      && existsSync(path.join(root, file)))
    .sort();
  const digest = createHash('sha256');
  files.forEach((file) => {
    const content = createHash('sha256').update(readFileSync(path.join(root, file))).digest('hex');
    digest.update(`${file}\0${content}\n`);
  });
  return digest.digest('hex');
}

const frontend = path.resolve(__dirname, '..');
// `node scripts/export.js --digest` prints the digest of the current sources.
if (process.argv.includes('--digest')) {
  console.log(sourceDigest(frontend));
  process.exit(0);
}
const basePath = process.argv.includes('--base-path');
const destination = path.resolve(
  frontend,
  '../server',
  basePath ? 'frontend_dist_base_path_template' : 'frontend_dist',
);
const result = spawnSync(process.execPath, [require.resolve('next/dist/bin/next'), 'build'], {
  cwd: frontend,
  env: {
    ...process.env,
    MAGE_FRONTEND_BASE_PATH: basePath ? '/CLOUD_NOTEBOOK_BASE_PATH_PLACEHOLDER_' : '',
  },
  stdio: 'inherit',
});
if (result.error) throw result.error;
if (result.status !== 0) process.exit(result.status || 1);
const output = path.join(frontend, 'out');
if (!existsSync(path.join(output, 'index.html'))) {
  throw new Error('Static export did not produce index.html');
}
// Webpack writes import.meta.url as the module's absolute file URL on the build machine
// (vscode, monaco-editor-wrapper and @codingame use it as a fallback when there is no
// page address). That put the builder's folders, user name included, in every installed
// MageML, and made builds differ by where they ran. The same text, from any folder:
// file:///mageml/frontend/... (I-999).
const BUILD_FOLDER = pathToFileURL(frontend).href;
function neutralize(dir) {
  readdirSync(dir, { withFileTypes: true }).forEach((entry) => {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      neutralize(full);
    } else if (/\.(js|html|css|json|map|txt)$/.test(entry.name)) {
      const text = readFileSync(full, 'utf8');
      if (text.includes(BUILD_FOLDER)) {
        writeFileSync(full, text.split(BUILD_FOLDER).join('file:///mageml/frontend'));
      }
    }
  });
}
neutralize(output);
rmSync(destination, { recursive: true, force: true });
cpSync(output, destination, { recursive: true });
writeFileSync(path.join(destination, 'source-digest.txt'), `${sourceDigest(frontend)}\n`);
