import { useState } from 'react';

import Button from '@oracle/elements/Button';
import Checkbox from '@oracle/elements/Checkbox';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Spacing from '@oracle/elements/Spacing';
import Table from '@components/shared/Table';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import { useError } from '@context/Error';

// What MageML keeps on this machine and in the project, and what of it can go
// (mage storage; mage_ai/system/storage/usage.py).

type Item = {
  bytes: number;
  last_used?: number;
  name: string;
  reason: string;
  removable: boolean;
};

type Area = {
  bytes: number;
  items: Item[];
  key: string;
  note?: string;
  path: string;
  removable_bytes: number;
  shown_path?: string;
  title: string;
};

type StorageState = {
  all: boolean;
  areas: Area[];
  older_than: number;
  result?: { bytes_freed: number; dry_run: boolean; errors: string[]; removed: any[] };
};

export function formatBytes(size?: number): string {
  if (size === undefined || size === null) {
    return '-';
  }
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let value = size;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return unit === 0 ? `${value} B` : `${value.toFixed(1)} ${units[unit]}`;
}

function body(response: any) {
  return response?.data || response;
}

function DiskUse() {
  const [showError] = useError(null, {}, [], { uuid: 'DiskUse' });
  const [state, setState] = useState<StorageState>(null);
  const [busy, setBusy] = useState<string>(null);
  const [olderThan, setOlderThan] = useState<string>('14');
  const [everything, setEverything] = useState<boolean>(false);
  const [selected, setSelected] = useState<string>(null);

  const days = Number(olderThan);
  const valid = olderThan !== '' && !Number.isNaN(days) && days >= 0;

  const measure = async () => {
    setBusy('measure');
    try {
      const result = body(await api.storages.detailAsync('default', {
        all: everything,
        older_than: days,
      }));
      if (result?.error) {
        showError({ response: result });
      } else {
        setState(result?.storage);
      }
    } finally {
      setBusy(null);
    }
  };

  const clean = () => {
    const total = (state?.areas || []).reduce((sum, a) => sum + a.removable_bytes, 0);
    if (typeof window !== 'undefined'
      && !window.confirm(`Remove ${formatBytes(total)} of builds, environments and run folders `
        + 'that can go? What a running build, run or worker holds stays.')) {
      return;
    }
    setBusy('clean');
    api.storages.updateAsync('default', {
      storage: { action: 'clean', all: everything, older_than: days },
    }).then((response: any) => {
      if (response?.error) {
        showError({ response });
      } else {
        setState(response?.storage);
      }
    }).finally(() => setBusy(null));
  };

  const total = (state?.areas || []).reduce((sum, a) => sum + a.bytes, 0);
  const chosen = (state?.areas || []).find(area => area.key === selected);
  const removable = (state?.areas || []).reduce((sum, a) => sum + a.removable_bytes, 0);

  return (
    <>
      <Headline level={5}>
        {state
          ? `${formatBytes(removable)} of the ${formatBytes(total)} MageML keeps can go`
          : 'Disk use: builds, environments and run folders'}
      </Headline>
      <Spacing mt={1}>
        <FlexContainer alignItems="center" flexWrap="wrap">
          <Text muted small>Unused for</Text>
          <Spacing mx={1}>
            <TextInput
              compact
              meta={{ error: valid ? null : '0 or more', touched: !valid }}
              onChange={e => setOlderThan(e.target.value)}
              small
              value={olderThan}
              width={64}
            />
          </Spacing>
          <Text muted small>days</Text>
          <Spacing mx={2}>
            <Checkbox
              checked={everything}
              label="Also the dependencies Rust blocks share (they build again)"
              onClick={() => setEverything(!everything)}
            />
          </Spacing>
          <Button disabled={!valid} loading={busy === 'measure'} onClick={measure} small>
            {state ? 'Measure again' : 'Measure'}
          </Button>
          {state && removable > 0 && (
            <Spacing ml={1}>
              <Button
                disabled={!valid}
                loading={busy === 'clean'}
                onClick={clean}
                primary
                small
              >
                Remove what can go
              </Button>
            </Spacing>
          )}
        </FlexContainer>
      </Spacing>

      {state?.result && !state.result.dry_run && (
        <Spacing mt={1}>
          <Text small>
            Freed {formatBytes(state.result.bytes_freed)} ({state.result.removed.length} items).
          </Text>
          {state.result.errors.map(error => (
            <Text danger key={error} small>{error}</Text>
          ))}
        </Spacing>
      )}

      {state && (
        <Spacing mt={2}>
          <Table
            columnFlex={[3, 3, 1, 1]}
            columns={[
              { uuid: 'Area' },
              { uuid: 'Where' },
              { rightAligned: true, uuid: 'Size' },
              { rightAligned: true, uuid: 'Can go' },
            ]}
            isSelectedRow={(index: number) => state.areas[index]?.key === selected}
            onClickRow={(index: number) => {
              const key = state.areas[index].key;
              setSelected(selected === key ? null : key);
            }}
            rows={state.areas.map(area => [
              <div key="title">
                <Text small>{area.title}</Text>
                {area.note && !area.key.startsWith('project_') && (
                  <Text muted xsmall>{area.note}</Text>
                )}
              </div>,
              <Text key="path" monospace muted small title={area.path}>
                {area.key.startsWith('project_') ? area.note : (area.shown_path || area.path)}
              </Text>,
              <Text key="size" monospace rightAligned small>{formatBytes(area.bytes)}</Text>,
              <Text
                bold={area.removable_bytes > 0}
                key="removable"
                monospace
                rightAligned
                small
              >
                {formatBytes(area.removable_bytes)}
              </Text>,
            ])}
            wrapColumns
          />
          {chosen ? (
            <Spacing mt={2}>
              <Text bold small>
                {chosen.title}: {chosen.items.filter(i => i.removable).length} of
                {' '}{chosen.items.length} can go
              </Text>
              <Spacing mt={1}>
                {[...chosen.items]
                  .sort((a, b) => b.bytes - a.bytes)
                  .slice(0, 50)
                  .map(item => (
                    <FlexContainer key={`${chosen.key}-${item.name}`}>
                      <div style={{ flex: '0 0 72px' }}>
                        <Text bold={item.removable} muted={!item.removable} xsmall>
                          {item.removable ? 'can go' : 'kept'}
                        </Text>
                      </div>
                      <div style={{ flex: '0 0 88px' }}>
                        <Text monospace xsmall>{formatBytes(item.bytes)}</Text>
                      </div>
                      <div style={{ flex: 1, minWidth: 0, overflowWrap: 'anywhere' }}>
                        <Text monospace xsmall>
                          {item.name} <Text inline muted xsmall>({item.reason})</Text>
                        </Text>
                      </div>
                    </FlexContainer>
                  ))}
                {chosen.items.length > 50 && (
                  <Text muted xsmall>and {chosen.items.length - 50} more</Text>
                )}
              </Spacing>
            </Spacing>
          ) : (
            <Spacing mt={1}>
              <Text muted xsmall>
                Click an area for what is in it. The same from a terminal: mage storage show
                --items, then mage storage clean.
              </Text>
            </Spacing>
          )}
        </Spacing>
      )}
    </>
  );
}

export default DiskUse;
