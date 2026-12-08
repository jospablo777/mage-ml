// Program output as a terminal shows it (block output, rich, tqdm): ANSI colors in the
// theme's palette, box drawing kept on one line (the output scrolls sideways for wide
// tables and panels), other lines wrapped, empty lines kept as lines.
import styled from 'styled-components';
import { useContext, useMemo } from 'react';
import { ThemeContext } from 'styled-components';

import { DARK_ANSI, LIGHT_ANSI, isLight } from './ansiPalette';
import { ansiLines } from './ansiParts';
import { MONO_FONT_FAMILY_REGULAR } from '@oracle/styles/fonts/primary';

// A terminal's line height: box drawing (┃) joins up from line to line.
const LINE_HEIGHT = 1.25;

const Lines = styled.div`
  color: ${props => props.theme?.content?.default || '#FFFFFF'};
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  line-height: ${LINE_HEIGHT};
  overflow-x: auto;

  > div {
    min-height: ${LINE_HEIGHT}em;
    white-space: pre-wrap;
    word-break: break-word;
  }

  > div.box {
    white-space: pre;
    word-break: normal;
  }
`;

type TerminalTextProps = {
  text?: string | null;
};

export default function TerminalText({ text }: TerminalTextProps) {
  const theme = useContext(ThemeContext);
  const palette = isLight(theme?.background?.codeArea) ? LIGHT_ANSI : DARK_ANSI;
  const lines = useMemo(() => ansiLines(text || '', palette), [text, palette]);
  return (
    <Lines>
      {lines.map((line, index) => (
        <div className={line.box ? 'box' : undefined} key={index}>
          {line.parts.map((part, partIndex) => (
            <span key={partIndex} style={part.style}>{part.content}</span>
          ))}
        </div>
      ))}
    </Lines>
  );
}
