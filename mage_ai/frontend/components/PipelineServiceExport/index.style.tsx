import styled from 'styled-components';
import dark from '@oracle/styles/themes/dark';
import { BORDER_RADIUS, BORDER_RADIUS_SMALL } from '@oracle/styles/units/borders';
import { FONT_FAMILY_MEDIUM, MONO_FONT_FAMILY_REGULAR } from '@oracle/styles/fonts/primary';
import { UNIT } from '@oracle/styles/units/spacing';

export const DialogStyle = styled.div`
  border-radius: ${BORDER_RADIUS}px;
  display: flex;
  flex-direction: column;
  max-height: 88vh;
  max-width: calc(100vw - ${UNIT * 4}px);
  overflow: hidden;
  width: ${UNIT * 124}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).panel};
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    box-shadow: ${(props.theme.shadow || dark.shadow).popup};
  `}
`;

export const HeaderStyle = styled.div`
  padding: ${UNIT * 2.5}px ${UNIT * 3}px ${UNIT * 2}px;

  ${props => `
    border-bottom: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const BodyStyle = styled.div`
  display: grid;
  gap: ${UNIT * 3}px;
  grid-template-columns: minmax(0, 1.1fr) minmax(0, 1fr);
  overflow: auto;
  padding: ${UNIT * 2.5}px ${UNIT * 3}px;

  @media (max-width: 900px) {
    grid-template-columns: minmax(0, 1fr);
  }
`;

export const FooterStyle = styled.div`
  padding: ${UNIT * 2}px ${UNIT * 3}px;

  ${props => `
    border-top: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const ListStyle = styled.div`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  max-height: ${UNIT * 46}px;
  min-height: ${UNIT * 20}px;
  overflow: auto;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const RowStyle = styled.div<{ selected: boolean }>`
  cursor: pointer;
  display: flex;
  gap: ${UNIT * 1.25}px;
  padding: ${UNIT}px ${UNIT * 1.5}px;

  ${props => `
    border-bottom: 1px solid ${(props.theme.borders || dark.borders).light};
    background-color: ${props.selected
      ? (props.theme.interactive || dark.interactive).defaultBackgroundTransparent
      : 'transparent'};

    &:hover {
      background-color: ${(props.theme.interactive || dark.interactive).defaultBackgroundTransparent};
    }
  `}
`;

export const CardStyle = styled.div`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  padding: ${UNIT * 2}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const TilesStyle = styled.div`
  display: grid;
  gap: ${UNIT}px;
  grid-template-columns: repeat(4, minmax(0, 1fr));
`;

export const TileStyle = styled.div`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  padding: ${UNIT}px ${UNIT * 1.25}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).popup};
  `}
`;

export const NumberStyle = styled.div`
  font-family: ${FONT_FAMILY_MEDIUM};
  font-size: 20px;
  line-height: 28px;
`;

export const PillStyle = styled.span`
  border-radius: ${UNIT * 1.5}px;
  display: inline-block;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 12px;
  line-height: 20px;
  margin: 0 ${UNIT / 2}px ${UNIT / 2}px 0;
  padding: 0 ${UNIT}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const CommandStyle = styled.pre`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 12px;
  line-height: 1.7;
  margin: 0;
  overflow-x: auto;
  padding: ${UNIT * 1.5}px;
  white-space: pre;

  ${props => `
    background-color: ${(props.theme.background || dark.background).popup};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const StepStyle = styled.div`
  display: grid;
  gap: ${UNIT * 1.5}px;
  grid-template-columns: ${UNIT * 3.5}px minmax(0, 1fr);
  padding: ${UNIT * 1.5}px 0;
`;

export const StepNumberStyle = styled.div`
  align-items: center;
  border-radius: 50%;
  display: flex;
  font-family: ${FONT_FAMILY_MEDIUM};
  font-size: 13px;
  height: ${UNIT * 3.5}px;
  justify-content: center;
  width: ${UNIT * 3.5}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const LinkButtonStyle = styled.button`
  background: none;
  border: none;
  cursor: pointer;
  font-size: 12px;
  padding: 0;
  text-decoration: underline;

  ${props => `
    color: ${(props.theme.content || dark.content).muted};
  `}

  &:disabled {
    cursor: default;
    opacity: 0.5;
    text-decoration: none;
  }
`;
