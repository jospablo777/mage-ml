import styled from 'styled-components';

import dark from '@oracle/styles/themes/dark';
import { BORDER_RADIUS_SMALL } from '@oracle/styles/units/borders';
import { FONT_FAMILY_MEDIUM } from '@oracle/styles/fonts/primary';
import { UNIT } from '@oracle/styles/units/spacing';

// One choice of a segmented control: buttons side by side, the selected one filled.
// `spacing` is the side padding in units.
const SegmentStyle = styled.button<{ selected: boolean; spacing?: number }>`
  cursor: pointer;
  font-family: ${FONT_FAMILY_MEDIUM};
  font-size: 13px;
  line-height: ${UNIT * 4}px;
  padding: 0 ${props => UNIT * (props.spacing || 1.5)}px;

  ${props => `
    background-color: ${props.selected
      ? (props.theme.interactive || dark.interactive).defaultBackgroundTransparent
      : 'transparent'};
    border: 1px solid ${props.selected
      ? (props.theme.content || dark.content).muted
      : (props.theme.borders || dark.borders).light};
    color: ${(props.theme.content || dark.content).default};
  `}

  &:first-child {
    border-radius: ${BORDER_RADIUS_SMALL}px 0 0 ${BORDER_RADIUS_SMALL}px;
  }

  &:last-child {
    border-radius: 0 ${BORDER_RADIUS_SMALL}px ${BORDER_RADIUS_SMALL}px 0;
  }

  & + & {
    margin-left: -1px;
  }
`;

export default SegmentStyle;
