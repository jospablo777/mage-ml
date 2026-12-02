import { useState } from 'react';

import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import { AlertTriangle, Check, Info } from '@oracle/icons';
import { CheckRowStyle, SectionStyle } from './index.style';
import { LinkButtonStyle } from '@components/PipelineServiceExport';
import { UNIT } from '@oracle/styles/units/spacing';

export function Section({
  children,
  right,
  subtitle,
  title,
}: {
  children: any;
  right?: any;
  subtitle?: string;
  title: string;
}) {
  return (
    <SectionStyle>
      <FlexContainer alignItems="flex-start" justifyContent="space-between">
        <div>
          <Text bold large>{title}</Text>
          {subtitle && (
            <Spacing mt={0.5}><Text muted small>{subtitle}</Text></Spacing>
          )}
        </div>
        {right && <div style={{ flexShrink: 0, marginLeft: UNIT * 2 }}>{right}</div>}
      </FlexContainer>
      <Spacing mt={2}>{children}</Spacing>
    </SectionStyle>
  );
}

export function CheckRow({
  children,
  detail,
  tone,
  title,
}: {
  children?: any;
  detail?: string;
  tone: 'ok' | 'bad' | 'note';
  title: string;
}) {
  return (
    <CheckRowStyle>
      <div style={{ paddingTop: 2 }}>
        {tone === 'ok' && <Check size={UNIT * 2} success />}
        {tone === 'bad' && <AlertTriangle danger size={UNIT * 2} />}
        {tone === 'note' && <Info muted size={UNIT * 2} />}
      </div>
      <div>
        <Text bold={tone !== 'note'} danger={tone === 'bad'}>{title}</Text>
        {detail && <Text muted small>{detail}</Text>}
        {children}
      </div>
    </CheckRowStyle>
  );
}

export function Expandable({ label, children }: { children: any; label: string }) {
  const [open, setOpen] = useState(false);

  return (
    <>
      <LinkButtonStyle onClick={() => setOpen(prev => !prev)} type="button">
        {open ? 'Hide' : label}
      </LinkButtonStyle>
      {open && <Spacing mt={1}>{children}</Spacing>}
    </>
  );
}
