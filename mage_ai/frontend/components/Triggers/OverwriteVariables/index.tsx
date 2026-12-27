import { useEffect, useState } from 'react';

import Button from '@oracle/elements/Button';
import Select from '@oracle/elements/Inputs/Select';
import Divider from '@oracle/elements/Divider';
import Flex from '@oracle/components/Flex';
import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Table from '@components/shared/Table';
import Text from '@oracle/elements/Text';
import TextArea from '@oracle/elements/Inputs/TextArea';
import TextInput from '@oracle/elements/Inputs/TextInput';
import ToggleSwitch from '@oracle/elements/Inputs/ToggleSwitch';
import { Add, Trash } from '@oracle/icons';
import { PADDING_UNITS, UNIT } from '@oracle/styles/units/spacing';
import { ToggleStyle } from '../RunPipelinePopup/index.style';
import { ignoreKeys } from '@utils/hash';
import { isJsonString } from '@utils/string';
import {
  RunVariableSpec,
  RunVariableTypes,
  normalizedTypes,
  typeSummary,
  valueProblem,
} from '@utils/models/runVariables';

type OverwriteVariablesProps = {
  borderless?: boolean;
  compact?: boolean;
  enableVariablesOverwrite: boolean;
  originalVariables?: { [keyof: string]: string };
  runtimeVariables: { [keyof: string]: string };
  setEnableVariablesOverwrite: (enableVariablesOverwrite: boolean) => void;
  setRuntimeVariables: (runtimeVariables: any) => void;
  // The pipeline's variable types: typed inputs, and each wrong value named.
  variableTypes?: RunVariableTypes;
};

function OverwriteVariables({
  borderless,
  compact,
  enableVariablesOverwrite,
  originalVariables,
  runtimeVariables,
  setEnableVariablesOverwrite,
  setRuntimeVariables,
  variableTypes,
}: OverwriteVariablesProps) {
  const specs = normalizedTypes(variableTypes);
  const [textAreaElementMapping, setTextAreaElementMapping] = useState({});
  const [newVariableUUID, setNewVariableUUID] = useState(null);
  const [newVariableValue, setNewVariableValue] = useState(null);

  useEffect(() => {
    const textAreaElementMappingInit = Object.entries(runtimeVariables || {})
      .reduce((acc, keyValPair) => {
        const [uuid, val] = keyValPair;
        const isUsingTextAreaEl = isJsonString(val)
          && typeof JSON.parse(val) === 'object'
          && !Array.isArray(JSON.parse(val))
          && JSON.parse(val) !== null;

        return {
          ...acc,
          [uuid]: isUsingTextAreaEl,
        };
      }, {});

    setTextAreaElementMapping(textAreaElementMappingInit);

  /*
   * The runtimeVariables prop is intentionally excluded from the dependency array
   * because adding it would convert the input element back to a normal TextInput
   * component once the user edits the variable value.
   */
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const buildValueRowEl = (uuid: string, value: string) => {
    const sharedValueElProps = {
      borderless: true,
      fullWidth: true,
      key: `variable_uuid_input_${uuid}`,
      monospace: true,
      onChange: (e) => {
        e.preventDefault();
        setRuntimeVariables(vars => ({
          ...vars,
          [uuid]: e.target.value,
        }));
      },
      paddingHorizontal: 0,
      placeholder: 'Variable value',
      title: value === null || typeof value === 'undefined' ? undefined : String(value),
      value,
    };

    const spec: RunVariableSpec = specs[uuid];
    if (spec?.type === 'boolean' || spec?.type === 'choice') {
      const options = spec.type === 'boolean'
        ? ['true', 'false']
        : (spec.values || []).map(v => String(v));
      return (
        <Select
          {...sharedValueElProps}
          value={value === null || typeof value === 'undefined' ? '' : String(value)}
        >
          <option value="">{spec.required ? 'Choose a value' : 'Not set'}</option>
          {options.map(option => <option key={option} value={option}>{option}</option>)}
        </Select>
      );
    }
    if (spec && ['date', 'integer', 'number'].includes(spec.type)) {
      return (
        <TextInput
          {...sharedValueElProps}
          placeholder={spec.type === 'date' ? 'YYYY-MM-DD' : 'Variable value'}
          type={spec.type === 'date' ? 'date' : 'number'}
          value={value === null || typeof value === 'undefined' ? '' : String(value)}
        />
      );
    }
    if (spec?.type === 'datetime') {
      return (
        <TextInput
          {...sharedValueElProps}
          placeholder="2026-12-01T10:00:00Z"
        />
      );
    }

    if (textAreaElementMapping[uuid]) {
      return (
        <TextArea
          {...sharedValueElProps}
          rows={1}
          value={value}
        />
      );
    }

    return (
      <TextInput {...sharedValueElProps} />
    );
  };

  // Declared variables the run has no value for yet get an empty row.
  const rows: [string, any][] = [
    ...Object.entries(runtimeVariables || {}),
    ...Object.keys(specs)
      .filter(name => !(name in (runtimeVariables || {})))
      .map(name => [name, ''] as [string, any]),
  ];

  const problemOf = (uuid: string, value: any): string | null => {
    const spec = specs[uuid];
    if (!spec) {
      return null;
    }
    if (value === null || typeof value === 'undefined' || String(value).trim() === '') {
      return spec.required ? 'Required.' : null;
    }
    const problem = valueProblem(spec, value);
    return problem ? `${String(value)} ${problem}.` : null;
  };

  return (
    <>
      {/*<ToggleStyle borderless={borderless}>
        <FlexContainer alignItems="center">
          <Spacing mr={2}>
            <ToggleSwitch
              checked={enableVariablesOverwrite}
              compact={compact}
              onCheck={setEnableVariablesOverwrite}
            />
          </Spacing>
          <Text
            bold={!compact}
            large={!compact}
          >
            Overwrite runtime variables
          </Text>
        </FlexContainer>
      </ToggleStyle>*/}

      {enableVariablesOverwrite && rows.length > 0
        && (
        <Table
          columnFlex={[null, 1, null]}
          columns={[
            {
              uuid: 'Variable',
            },
            {
              uuid: 'Value',
            },
            {
              label: () => '',
              uuid: 'Action'
            },
          ]}
          rows={rows.map(([uuid, value]) => [
            <div key={`variable_${uuid}`}>
              <Text default monospace>
                {uuid}
              </Text>
              {specs[uuid] && (
                <Text muted small>
                  {typeSummary(specs[uuid])}
                </Text>
              )}
              {specs[uuid]?.description && (
                <Text muted small>
                  {specs[uuid].description}
                </Text>
              )}
            </div>,
            <div key={`value_${uuid}`}>
              {buildValueRowEl(uuid, value)}
              {specs[uuid] && problemOf(uuid, value) && (
                <Text danger small>
                  {problemOf(uuid, value)}
                </Text>
              )}
            </div>,
            !originalVariables?.[uuid] && !specs[uuid] && (
              <Button
                iconOnly
                onClick={() => {
                  setRuntimeVariables(prev => ignoreKeys(prev, [uuid]))
                }}
              >
                <Trash default />
              </Button>
            ),
          ])}
        />
      )}

      <Spacing p={PADDING_UNITS}>
        <FlexContainer alignItems="center">
          <Flex flex={1}>
            <TextInput
              fullWidth
              monospace
              onChange={e => setNewVariableUUID(e.target.value)}
              placeholder="New variable UUID"
              value={newVariableUUID || ''}
            />
          </Flex>

          <Spacing mr={1} />

          <Flex flex={1}>
            <TextInput
              fullWidth
              monospace
              onChange={e => setNewVariableValue(e.target.value)}
              placeholder="Variable value"
              value={newVariableValue || ''}
            />
          </Flex>

          <Spacing mr={1} />

          <Button
            beforeIcon={<Add />}
            disabled={!newVariableUUID || !newVariableValue}
            onClick={() => {
              setRuntimeVariables(vars => ({
                ...vars,
                [newVariableUUID]: newVariableValue,
              }));
              setNewVariableUUID(null);
              setNewVariableValue(null);
            }}
          >
            Add runtime variable
          </Button>
        </FlexContainer>
      </Spacing>

      <Divider light />
    </>
  );
}

export default OverwriteVariables;
