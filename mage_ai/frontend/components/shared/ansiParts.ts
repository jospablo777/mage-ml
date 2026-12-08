// ANSI-escaped text as styled parts, the theme's palette for the 16 standard colors
// (components/shared/ansiPalette.ts). Pure, so `yarn test:unit` runs it under Node.
import Anser from 'anser';

import { ANSI_ORDER, color256 } from './ansiPalette.ts';
import type { AnsiPalette } from './ansiPalette.ts';

export type AnsiPart = {
  content: string;
  style: { [key: string]: string };
};

const STANDARD: { [className: string]: keyof AnsiPalette } = Object.fromEntries(
  ANSI_ORDER.map(key => [
    `ansi-${key.replace(/[A-Z]/g, letter => `-${letter.toLowerCase()}`)}`,
    key,
  ]),
);

function cssColor(
  className: string | null,
  truecolor: string | null,
  palette: AnsiPalette,
): string | null {
  if (!className) {
    return null;
  }
  if (className === 'ansi-truecolor' && truecolor) {
    return `rgb(${truecolor})`;
  }
  const indexed = /^ansi-palette-(\d+)$/.exec(className);
  if (indexed) {
    return color256(Number(indexed[1]), palette);
  }
  const key = STANDARD[className];
  return key ? palette[key] : null;
}

export function ansiParts(text: string, palette: AnsiPalette): AnsiPart[] {
  const entries = Anser.ansiToJson(text || '', {
    json: true,
    remove_empty: true,
    use_classes: true,
  });
  return entries.map((entry) => {
    let color = cssColor(entry.fg, entry.fg_truecolor, palette);
    let background = cssColor(entry.bg, entry.bg_truecolor, palette);
    const decorations: string[] = entry.decorations || [];
    const style: { [key: string]: string } = {};
    if (decorations.includes('reverse')) {
      [color, background] = [background || 'var(--ansi-background, #1E1F24)',
        color || 'var(--ansi-foreground, currentColor)'];
    }
    if (color) style.color = color;
    if (background) style.backgroundColor = background;
    if (decorations.includes('bold')) style.fontWeight = '700';
    if (decorations.includes('dim')) style.opacity = '0.7';
    if (decorations.includes('italic')) style.fontStyle = 'italic';
    const lines = ['underline', 'strikethrough']
      .filter(d => decorations.includes(d))
      .map(d => (d === 'strikethrough' ? 'line-through' : d));
    if (lines.length) style.textDecoration = lines.join(' ');
    if (decorations.includes('hidden')) style.visibility = 'hidden';
    return { content: entry.content, style };
  });
}

// OSC sequences (ESC ] ... BEL or ESC \): rich's file links (OSC 8), window titles. Their
// visible text, between an OSC 8 opening and closing, stays.
const OSC = /\u001b\][^\u0007\u001b]*(?:\u0007|\u001b\\)/g;
// Box drawing and blocks: tables, panels and bars, which wrapping would break apart.
const BOX = /[─-▟]/;

/** Terminal text as lines of styled parts, as a terminal shows it: one trailing newline
 * dropped, a line's carriage returns keeping what was written last, OSC sequences out. */
export function ansiLines(text: string, palette: AnsiPalette): {
  box: boolean;
  parts: AnsiPart[];
}[] {
  const rows = (text || '')
    .replace(OSC, '')
    .replace(/\r?\n$/, '')
    .split('\n')
    .map(line => {
      const written = line.replace(/\r$/, '').split('\r');
      return written.filter(segment => segment.length).pop() ?? '';
    });
  // Parsed whole, so a color opened on one line goes on to the next, as in a terminal.
  const lines: AnsiPart[][] = [[]];
  ansiParts(rows.join('\n'), palette).forEach(part => {
    part.content.split('\n').forEach((piece, index) => {
      if (index > 0) {
        lines.push([]);
      }
      if (piece.length) {
        lines[lines.length - 1].push({ content: piece, style: part.style });
      }
    });
  });
  return lines.map(parts => ({ box: parts.some(p => BOX.test(p.content)), parts }));
}
