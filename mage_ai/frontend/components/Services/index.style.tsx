import styled from 'styled-components';

import dark from '@oracle/styles/themes/dark';
import { BORDER_RADIUS, BORDER_RADIUS_SMALL } from '@oracle/styles/units/borders';
import {
  FONT_FAMILY_MEDIUM,
  FONT_FAMILY_REGULAR,
  MONO_FONT_FAMILY_REGULAR,
} from '@oracle/styles/fonts/primary';
import { UNIT } from '@oracle/styles/units/spacing';

export const PageStyle = styled.div`
  display: grid;
  gap: ${UNIT * 2}px;
  grid-template-columns: ${UNIT * 34}px minmax(0, 1fr);
  min-height: calc(100vh - ${UNIT * 16}px);

  @media (max-width: 1000px) {
    grid-template-columns: minmax(0, 1fr);
  }
`;

export const RailStyle = styled.div`
  border-radius: ${BORDER_RADIUS}px;
  height: fit-content;
  overflow: hidden;
  position: sticky;
  top: ${UNIT * 2}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}

  @media (max-width: 1000px) {
    position: static;
  }
`;

export const RailItemStyle = styled.button<{ selected: boolean }>`
  background: none;
  border: none;
  cursor: pointer;
  display: block;
  padding: ${UNIT * 1.25}px ${UNIT * 1.5}px;
  text-align: left;
  width: 100%;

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

export const SectionStyle = styled.section`
  border-radius: ${BORDER_RADIUS}px;
  padding: ${UNIT * 2.5}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const TwoColumnsStyle = styled.div`
  display: grid;
  gap: ${UNIT * 2}px;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);

  @media (max-width: 1400px) {
    grid-template-columns: minmax(0, 1fr);
  }
`;

export const HeaderStyle = styled.div`
  align-items: flex-start;
  display: flex;
  flex-wrap: wrap;
  gap: ${UNIT * 2}px;
  justify-content: space-between;
`;

export const NameInputStyle = styled.input`
  background: none;
  border: none;
  border-bottom: 1px dashed transparent;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 22px;
  line-height: 32px;
  outline: none;
  padding: 0;
  width: 100%;

  ${props => `
    color: ${(props.theme.content || dark.content).active || (props.theme.content || dark.content).default};

    &:hover, &:focus {
      border-bottom-color: ${(props.theme.borders || dark.borders).light};
    }
  `}
`;

export const DescriptionInputStyle = styled.input`
  background: none;
  border: none;
  font-family: ${FONT_FAMILY_REGULAR};
  font-size: 14px;
  outline: none;
  padding: 0;
  width: 100%;

  ${props => `
    color: ${(props.theme.content || dark.content).muted};
  `}
`;

export const StatusPillStyle = styled.span<{ tone: 'ok' | 'bad' | 'neutral' }>`
  align-items: center;
  border-radius: ${UNIT * 2}px;
  display: inline-flex;
  font-family: ${FONT_FAMILY_MEDIUM};
  font-size: 12px;
  gap: ${UNIT / 2}px;
  line-height: 24px;
  padding: 0 ${UNIT * 1.25}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    color: ${props.tone === 'bad'
      ? (props.theme.accent || dark.accent).negative
      : (props.theme.content || dark.content).default};
  `}
`;

export const PipelineRowStyle = styled.div`
  display: grid;
  gap: ${UNIT * 2}px;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.4fr) auto;
  padding: ${UNIT * 1.5}px 0;

  ${props => `
    border-bottom: 1px solid ${(props.theme.borders || dark.borders).light};
  `}

  &:last-child {
    border-bottom: none;
  }

  @media (max-width: 760px) {
    grid-template-columns: minmax(0, 1fr) auto;
  }
`;

export const StartChipStyle = styled.span`
  align-items: center;
  border-radius: ${UNIT * 1.5}px;
  display: inline-flex;
  font-family: ${FONT_FAMILY_REGULAR};
  font-size: 12px;
  gap: ${UNIT / 2}px;
  line-height: 22px;
  margin: 0 ${UNIT / 2}px ${UNIT / 2}px 0;
  padding: 0 ${UNIT}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).popup};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const ChipCloseStyle = styled.button`
  background: none;
  border: none;
  cursor: pointer;
  display: inline-flex;
  padding: 0;
`;

export const SelectStyle = styled.select`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 12px;
  height: ${UNIT * 3.5}px;
  padding: 0 ${UNIT}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).popup};
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const FlowStyle = styled.div`
  align-items: center;
  display: flex;
  flex-wrap: wrap;
  gap: ${UNIT}px;
  padding: ${UNIT / 2}px 0;
`;

export const FlowNodeStyle = styled.span`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  font-family: ${MONO_FONT_FAMILY_REGULAR};
  font-size: 12px;
  line-height: 26px;
  padding: 0 ${UNIT}px;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
    color: ${(props.theme.content || dark.content).default};
  `}
`;

export const CheckRowStyle = styled.div`
  display: grid;
  gap: ${UNIT * 1.25}px;
  grid-template-columns: ${UNIT * 2.5}px minmax(0, 1fr);
  padding: ${UNIT}px 0;
`;

export const TableStyle = styled.table`
  border-collapse: collapse;
  width: 100%;

  td, th {
    padding: ${UNIT * 0.75}px ${UNIT}px ${UNIT * 0.75}px 0;
    text-align: left;
    vertical-align: top;
    ${props => `border-bottom: 1px solid ${(props.theme.borders || dark.borders).light};`}
  }
`;

export const PickerStyle = styled.div`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  margin-top: ${UNIT}px;
  max-height: ${UNIT * 36}px;
  overflow: auto;

  ${props => `
    border: 1px solid ${(props.theme.borders || dark.borders).light};
  `}
`;

export const PickerRowStyle = styled.div`
  cursor: pointer;
  display: flex;
  gap: ${UNIT}px;
  padding: ${UNIT * 0.75}px ${UNIT * 1.25}px;

  ${props => `
    border-bottom: 1px solid ${(props.theme.borders || dark.borders).light};

    &:hover {
      background-color: ${(props.theme.interactive || dark.interactive).defaultBackgroundTransparent};
    }
  `}
`;

export const EmptyStyle = styled.div`
  border-radius: ${BORDER_RADIUS}px;
  padding: ${UNIT * 4}px;

  ${props => `
    border: 1px dashed ${(props.theme.borders || dark.borders).light};
  `}
`;

export const StepsStyle = styled.div`
  display: grid;
  gap: ${UNIT * 1.5}px;
  grid-template-columns: repeat(3, minmax(0, 1fr));

  @media (max-width: 900px) {
    grid-template-columns: minmax(0, 1fr);
  }
`;

export const StepCardStyle = styled.div`
  border-radius: ${BORDER_RADIUS_SMALL}px;
  padding: ${UNIT * 2}px;

  ${props => `
    background-color: ${(props.theme.background || dark.background).popup};
  `}
`;
