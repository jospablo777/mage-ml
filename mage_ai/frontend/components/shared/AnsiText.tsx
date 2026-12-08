// Text with ANSI escapes (block output, logs, rich's terminal output) in the theme's colors:
// the 16 standard colors from the terminal's palette (readable in the dark and light
// themes), 256 and true colors as written. It replaces ansi-to-react, whose fixed palette
// drew dark red on the dark output.
import { useContext, useMemo } from 'react';
import { ThemeContext } from 'styled-components';

import { DARK_ANSI, LIGHT_ANSI, isLight } from './ansiPalette';
import { ansiParts } from './ansiParts';

type AnsiTextProps = {
  children?: string | null;
};

export default function AnsiText({ children }: AnsiTextProps) {
  const theme = useContext(ThemeContext);
  const palette = isLight(theme?.background?.codeArea) ? LIGHT_ANSI : DARK_ANSI;
  const parts = useMemo(
    () => ansiParts(typeof children === 'string' ? children : String(children ?? ''), palette),
    [children, palette],
  );
  return (
    <>
      {parts.map((part, index) => (
        Object.keys(part.style).length
          ? <span key={index} style={part.style}>{part.content}</span>
          : <span key={index}>{part.content}</span>
      ))}
    </>
  );
}
