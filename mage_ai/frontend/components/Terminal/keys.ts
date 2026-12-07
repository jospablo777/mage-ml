/*
 * The terminal's own shortcuts. Everything else goes to the shell, so these use keys a
 * shell does not: Cmd+F or Ctrl+Shift+F to find (Ctrl+F alone is readline's "forward one
 * character"), Cmd or Ctrl with =, - and 0 to zoom. Both forms work on every system, so
 * nothing depends on guessing the OS from the browser. No imports: Node runs it in
 * tests/unit.
 */

export const DEFAULT_FONT_SIZE = 13;
export const MIN_FONT_SIZE = 9;
export const MAX_FONT_SIZE = 24;
export const FONT_SIZE_STORAGE_KEY = 'terminal_font_size';

export type TerminalAction = 'search' | 'zoomIn' | 'zoomOut' | 'zoomReset';

type KeyLike = {
  altKey?: boolean;
  ctrlKey?: boolean;
  key: string;
  metaKey?: boolean;
  shiftKey?: boolean;
};

export function terminalShortcut(event: KeyLike): TerminalAction | null {
  if (event.altKey || (event.metaKey && event.ctrlKey)) {
    return null;
  }
  const key = (event.key || '').toLowerCase();
  if (key === 'f') {
    const cmd = event.metaKey && !event.shiftKey;
    const ctrlShift = event.ctrlKey && event.shiftKey;
    return cmd || ctrlShift ? 'search' : null;
  }
  if (!event.metaKey && !event.ctrlKey) {
    return null;
  }
  if (key === '=' || key === '+') {
    return 'zoomIn';
  }
  if (key === '-' || key === '_') {
    return 'zoomOut';
  }
  if (key === '0') {
    return 'zoomReset';
  }
  return null;
}

export function nextFontSize(size: number, action: TerminalAction): number {
  const current = Number.isFinite(size) ? size : DEFAULT_FONT_SIZE;
  if (action === 'zoomReset') {
    return DEFAULT_FONT_SIZE;
  }
  const step = action === 'zoomIn' ? 1 : action === 'zoomOut' ? -1 : 0;
  return Math.min(MAX_FONT_SIZE, Math.max(MIN_FONT_SIZE, Math.round(current) + step));
}

// A stored size that is not a number in range gives the default.
export function storedFontSize(value: unknown): number {
  const size = Number(value);
  if (!Number.isFinite(size) || size < MIN_FONT_SIZE || size > MAX_FONT_SIZE) {
    return DEFAULT_FONT_SIZE;
  }
  return Math.round(size);
}
