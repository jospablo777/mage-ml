import styled from 'styled-components';

import dark from '@oracle/styles/themes/dark';
import { BORDER_RADIUS } from '@oracle/styles/units/borders';
import { UNIT } from '@oracle/styles/units/spacing';

// A bordered panel on the page background, one below another (the stream pages).
const PanelStyle = styled.div`
  border-radius: ${BORDER_RADIUS}px;
  margin-bottom: ${UNIT * 1.5}px;
  padding: ${UNIT * 1.5}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).panel};
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export default PanelStyle;
