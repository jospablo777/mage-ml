/*
 * File paths in the terminal's output that open in MageML's file editor: block files and
 * project files that tracebacks, `ls`, `grep -n` and compilers print. A path inside the
 * project (absolute under its folder, or relative to it, where the shell starts) links to
 * the file; others are left as text. No imports: Node runs it in tests/unit.
 */

const EXTENSIONS = [
  'py', 'sql', 'r', 'R', 'rs', 'yaml', 'yml', 'toml', 'json', 'md', 'txt', 'csv', 'ipynb',
  'sh', 'js', 'ts', 'tsx', 'html', 'css', 'cfg', 'ini', 'lock',
];

// A path segment: letters, digits, dot, dash, underscore, @ and +; no spaces.
// The extension ends the path: `sum.rs` is not `sum.r` followed by s.
const PATH = `(?:/|\\./|~/)?(?:[\\w.@+-]+/)*[\\w.@+-]+\\.(?:${EXTENSIONS.join('|')})(?![\\w])`;
const MATCHER = new RegExp(`(^|[\\s"'(\\[=:,])(${PATH})(?::(\\d+)(?::\\d+)?|", line (\\d+))?`, 'g');

export type FileLink = {
  // Position in the line, in characters, of the text that links.
  start: number;
  end: number;
  // The file, relative to the project.
  path: string;
  line?: number;
};

// macOS's /var, /tmp and /etc are links to /private/...: a program that resolves its folder
// prints the other form of the project's path.
function roots(root: string): string[] {
  if (/^\/private\/(var|tmp|etc)\//.test(root)) {
    return [root, root.slice('/private'.length)];
  }
  if (/^\/(var|tmp|etc)\//.test(root)) {
    return [root, `/private${root}`];
  }
  return [root];
}

function inProject(path: string, repoPath: string): string | null {
  if (path.startsWith('~/')) {
    return null;
  }
  if (path.startsWith('/')) {
    const root = (repoPath || '').replace(/\/+$/, '');
    const found = root ? roots(root).find(r => path.startsWith(`${r}/`)) : null;
    return found ? path.slice(found.length + 1) : null;
  }
  const relative = path.startsWith('./') ? path.slice(2) : path;
  // Out of the project, or a version number such as 1.2.txt is not likely; .. leaves it.
  if (relative.split('/').some(part => part === '..')) {
    return null;
  }
  return relative;
}

export function fileLinks(line: string, repoPath: string): FileLink[] {
  const links: FileLink[] = [];
  MATCHER.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = MATCHER.exec(line)) !== null) {
    const [, before, path, colonLine, tracebackLine] = match;
    const relative = inProject(path, repoPath);
    if (relative) {
      const start = match.index + before.length;
      const number = Number(colonLine || tracebackLine);
      links.push({
        end: start + path.length,
        line: Number.isFinite(number) && number > 0 ? number : undefined,
        path: relative,
        start,
      });
    }
  }
  return links;
}

// The file editor's address for a link.
export function fileHref(basePath: string, link: FileLink): string {
  return `${basePath || ''}/files?file_path=${encodeURIComponent(link.path)}`;
}
