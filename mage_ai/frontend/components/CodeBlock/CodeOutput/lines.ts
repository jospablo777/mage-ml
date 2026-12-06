// Lines of printed text a block's output shows: the last ones, under a line that says how
// many came before. A block that printed 300,000 lines crashed the editor's page
// (`push(...lines)` past the engine's argument limit), and 100,000 took 12 s to show.
export const MAX_OUTPUT_LINES_SHOWN = 2000;

// Appends text's lines to lines, without spreading them as arguments.
export function appendLines(lines: any[], text: string) {
  const parts = text.split('\n');
  for (let i = 0; i < parts.length; i++) {
    lines.push(parts[i]);
  }
}

// The last MAX_OUTPUT_LINES_SHOWN lines of text, after a line that says how many are left
// out; the lines as they are when there are fewer.
export function lastLinesShown(lines: any[]): any[] {
  if (lines.length <= MAX_OUTPUT_LINES_SHOWN) {
    return lines;
  }
  const hidden = lines.length - MAX_OUTPUT_LINES_SHOWN;

  return [
    `${hidden.toLocaleString()} earlier lines not shown: the last `
      + `${MAX_OUTPUT_LINES_SHOWN.toLocaleString()} of ${lines.length.toLocaleString()}.`,
  ].concat(lines.slice(hidden));
}
