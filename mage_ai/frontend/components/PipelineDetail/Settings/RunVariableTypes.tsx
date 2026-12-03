import { useMemo, useState } from 'react';

import Button from '@oracle/elements/Button';
import Checkbox from '@oracle/elements/Checkbox';
import FlexContainer from '@oracle/components/FlexContainer';
import Select from '@oracle/elements/Inputs/Select';
import Spacing from '@oracle/elements/Spacing';
import Table from '@components/shared/Table';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import { Add } from '@oracle/icons';
import {
  LIST_ITEM_TYPES,
  RUN_VARIABLE_TYPES,
  RunVariableSpec,
  RunVariableTypeName,
  RunVariableTypes as RunVariableTypesType,
  normalizedTypes,
} from '@utils/models/runVariables';

type RunVariableTypesProps = {
  onChange: (types: RunVariableTypesType | null) => void;
  types?: RunVariableTypesType;
  variables?: { [name: string]: any };
};

// The options each type keeps when the type changes.
const OPTIONS_OF = {
  choice: ['values'],
  integer: ['min', 'max'],
  list: ['items'],
  number: ['min', 'max'],
  string: ['pattern', 'min_length', 'max_length'],
};

function compact(spec: RunVariableSpec): RunVariableTypeName | RunVariableSpec {
  const kept = Object.entries(spec).filter(([key, value]) => (
    key === 'type' || (value !== null && typeof value !== 'undefined' && value !== ''
      && value !== false && !(Array.isArray(value) && !value.length))
  ));
  return kept.length === 1 ? spec.type : Object.fromEntries(kept) as RunVariableSpec;
}

function parsedValue(text: string) {
  try {
    const value = JSON.parse(text);
    return typeof value === 'number' || typeof value === 'boolean' ? value : text;
  } catch {
    return text;
  }
}

function RunVariableTypes({
  onChange,
  types,
  variables,
}: RunVariableTypesProps) {
  const [newName, setNewName] = useState<string>('');
  const specs = useMemo(() => normalizedTypes(types), [types]);
  const names = useMemo(() => Array.from(new Set([
    ...Object.keys(variables || {}),
    ...Object.keys(specs),
  ])), [specs, variables]);

  const update = (name: string, spec: RunVariableSpec | null) => {
    const next = { ...(types || {}) };
    if (spec) {
      next[name] = compact(spec);
    } else {
      delete next[name];
    }
    onChange(Object.keys(next).length ? next : null);
  };

  const numberInput = (name: string, spec: RunVariableSpec, key: 'min' | 'max') => (
    <TextInput
      compact
      monospace
      onChange={e => update(name, {
        ...spec,
        [key]: e.target.value === '' ? undefined : Number(e.target.value),
      })}
      placeholder={key}
      small
      type="number"
      value={typeof spec[key] === 'number' ? String(spec[key]) : ''}
    />
  );

  const limits = (name: string, spec: RunVariableSpec) => {
    if (spec.type === 'integer' || spec.type === 'number') {
      return (
        <FlexContainer alignItems="center">
          {numberInput(name, spec, 'min')}
          <Spacing mr={1} />
          {numberInput(name, spec, 'max')}
        </FlexContainer>
      );
    }
    if (spec.type === 'choice') {
      return (
        <TextInput
          compact
          monospace
          onChange={e => update(name, {
            ...spec,
            values: e.target.value.split(',').map(v => v.trim()).filter(Boolean)
              .map(parsedValue),
          })}
          placeholder="eu, us"
          small
          value={(spec.values || []).join(', ')}
        />
      );
    }
    if (spec.type === 'string') {
      return (
        <TextInput
          compact
          monospace
          onChange={e => update(name, { ...spec, pattern: e.target.value || undefined })}
          placeholder="pattern"
          small
          value={spec.pattern || ''}
        />
      );
    }
    if (spec.type === 'list') {
      return (
        <Select
          compact
          monospace
          onChange={e => update(name, { ...spec, items: e.target.value })}
          small
          value={spec.items || 'string'}
        >
          {LIST_ITEM_TYPES.map(kind => <option key={kind} value={kind}>{kind} items</option>)}
        </Select>
      );
    }
    return null;
  };

  return (
    <>
      {names.length >= 1 && (
        <Table
          columnFlex={[null, null, null, 1, 1]}
          columns={[
            { uuid: 'Variable' },
            { uuid: 'Type' },
            { uuid: 'Required' },
            { uuid: 'Limits' },
            { uuid: 'Description' },
          ]}
          rows={names.map((name) => {
            const spec = specs[name];
            return [
              <Text key={`name_${name}`} monospace>{name}</Text>,
              <Select
                compact
                key={`type_${name}`}
                monospace
                onChange={(e) => {
                  const kind = e.target.value as RunVariableTypeName;
                  if (!kind) {
                    update(name, null);
                    return;
                  }
                  const kept = Object.fromEntries(Object.entries(spec || {}).filter(
                    ([key]) => ['required', 'description', ...(OPTIONS_OF[kind] || [])]
                      .includes(key),
                  ));
                  update(name, { ...kept, type: kind } as RunVariableSpec);
                }}
                small
                value={spec?.type || ''}
              >
                <option value="">any (not checked)</option>
                {RUN_VARIABLE_TYPES.map(kind => <option key={kind} value={kind}>{kind}</option>)}
              </Select>,
              <Checkbox
                checked={!!spec?.required}
                disabled={!spec}
                key={`required_${name}`}
                onClick={() => spec && update(name, { ...spec, required: !spec.required })}
              />,
              spec ? limits(name, spec) : <div key={`limits_${name}`} />,
              <TextInput
                compact
                disabled={!spec}
                key={`description_${name}`}
                onChange={e => spec && update(name, {
                  ...spec,
                  description: e.target.value || undefined,
                })}
                placeholder="shown in run forms"
                small
                value={spec?.description || ''}
              />,
            ];
          })}
        />
      )}

      <Spacing mt={1}>
        <FlexContainer alignItems="center">
          <TextInput
            compact
            monospace
            onChange={e => setNewName(e.target.value)}
            placeholder="a variable without a default"
            small
            value={newName}
          />
          <Spacing mr={1} />
          <Button
            beforeIcon={<Add />}
            compact
            disabled={!/^[A-Za-z_][A-Za-z0-9_]*$/.test(newName) || names.includes(newName)}
            onClick={() => {
              update(newName, { required: true, type: 'string' });
              setNewName('');
            }}
            small
          >
            Add variable
          </Button>
        </FlexContainer>
      </Spacing>
    </>
  );
}

export default RunVariableTypes;
