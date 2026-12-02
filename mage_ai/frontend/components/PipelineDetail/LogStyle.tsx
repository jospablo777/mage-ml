import styled from 'styled-components';

import dark from '@oracle/styles/themes/dark';
import { MONO_FONT_FAMILY_REGULAR } from '@oracle/styles/fonts/primary';
import { UNIT } from '@oracle/styles/units/spacing';

// A command's log or a diff as it printed it (reproductions, fusion checks, incidents); with
// maxHeight it scrolls past that height.
const LogStyle = styled.pre<{ maxHeight?: number }>`
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 12px;
  line-height: 18px;
  margin: 0;
  padding: ${UNIT}px;
  white-space: pre-wrap;
  word-break: break-word;

  ${props => props.maxHeight ? `
    max-height: ${props.maxHeight}px;
    overflow: auto;
  ` : ''}

  ${props => `
    background-color: ${(props.theme.background || dark.background).codeArea};
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    border-radius: ${UNIT / 2}px;
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export default LogStyle;
