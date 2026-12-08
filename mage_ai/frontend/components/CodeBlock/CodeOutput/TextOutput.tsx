import React from 'react';
import TerminalText from '@components/shared/TerminalText';

import { OutputRowStyle, OutputRowProps } from './index.style';
import { isObject } from '@utils/hash';

export type TextOutputProps = {
  value: string | { text_data: string } | { text_data: string }[];
} & OutputRowProps;

function TextOutput({ value, ...outputRowSharedProps }: TextOutputProps) {
  let textArr = [];

  if (value) {
    if (typeof value === 'string') {
      textArr = value.split('\\n');
    } else if (Array.isArray(value)) {
      textArr = value.map(v => v?.text_data);
    } else if (isObject(value)) {
      textArr = [value?.text_data];
    } else {
      textArr = [String(value)];
    }
  }

  return (
    <OutputRowStyle {...outputRowSharedProps}>
      {/* As before, a literal \\n in the text ends a line too. */}
      <TerminalText text={textArr.filter(t => typeof t === 'string').join('\n')} />
    </OutputRowStyle>
  );
}

export default TextOutput;
