import { useMemo, useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Select from '@oracle/elements/Inputs/Select';
import Spacing from '@oracle/elements/Spacing';
import Table from '@components/shared/Table';
import Text from '@oracle/elements/Text';
import TextArea from '@oracle/elements/Inputs/TextArea';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import { useError } from '@context/Error';

// The project's Feast repository (FEATURE_STORES_PAGE.md): its registry, each feature
// service's signature against the newest one saved in the project, skew and training sets.

type Compared = { differences: string[]; notes: string[]; same: boolean };

type ServiceState = {
  compared?: Compared | null;
  error?: string;
  name: string;
  saved?: { digest: string; path: string; saved_at?: string }[];
  signature?: {
    digest: string;
    entities: { [key: string]: string };
    features: { dtype?: string; ref: string }[];
  };
};

type FeatureStoreState = {
  configured: boolean;
  error?: string;
  registry?: {
    entities: { join_keys: string[]; name: string }[];
    feast_version?: string;
    feature_services: { name: string }[];
    feature_views: {
      entity_columns: { name: string }[];
      features: { dtype: string; name: string }[];
      name: string;
      online: boolean;
      ttl_seconds?: number;
    }[];
    on_demand_feature_views: {
      features: { dtype: string; name: string }[];
      name: string;
      sources: string[];
    }[];
    project: string;
  };
  repo?: string;
  result?: { action: string; [key: string]: any };
  services: ServiceState[];
  worker?: string;
};

function plural(count: number, word: string) {
  return `${count} ${word}${count === 1 ? '' : 's'}`;
}

function headline(state: FeatureStoreState): string {
  if (!state?.registry) {
    return 'The feature store is not set up';
  }
  const changed = state.services.filter(s => s.compared && !s.compared.same);
  const unsaved = state.services.filter(s => !s.compared && !s.error);
  const counts = `${plural(state.services.length, 'feature service')}, `
    + `${plural(state.registry.feature_views.length
      + (state.registry.on_demand_feature_views || []).length, 'view')}`;
  if (changed.length) {
    return `${counts}; ${changed.map(s => s.name).join(', ')} changed since `
      + `${changed.length === 1 ? 'its' : 'their'} saved signature`;
  }
  if (unsaved.length === state.services.length) {
    return `${counts}; no training signature saved yet`;
  }
  return `${counts}; every saved signature still matches`;
}

// Entity rows from CSV text: a header of entity keys, then one row per entity.
export function parseEntityRows(text: string): { [key: string]: any }[] {
  const lines = (text || '').split('\n').map(line => line.trim()).filter(Boolean);
  if (lines.length < 2) {
    return [];
  }
  const keys = lines[0].split(',').map(k => k.trim());
  return lines.slice(1).map((line) => {
    const values = line.split(',').map(v => v.trim());
    return keys.reduce((row, key, idx) => {
      const value = values[idx];
      const number = Number(value);
      return {
        ...row,
        [key]: value !== '' && !Number.isNaN(number) ? number : value,
      };
    }, {});
  });
}

function FeatureStores() {
  const [showError] = useError(null, {}, [], { uuid: 'FeatureStores' });
  const { data, mutate, isValidating } = api.feature_stores.detail('default', {}, {
    revalidateOnFocus: false,
  });
  const [updated, setUpdated] = useState<FeatureStoreState>(null);
  const [busy, setBusy] = useState<string>(null);
  const [skewService, setSkewService] = useState<string>('');
  const [entityText, setEntityText] = useState<string>('');
  const [trainingService, setTrainingService] = useState<string>('');
  const [entitiesPath, setEntitiesPath] = useState<string>('');
  const [outPath, setOutPath] = useState<string>('');

  const state: FeatureStoreState = updated || data?.feature_store;

  const act = (action: string, payload: { [key: string]: any }) => {
    setBusy(action);
    api.feature_stores.updateAsync('default', {
      feature_store: { action, ...payload },
    }).then((response: any) => {
      if (response?.error) {
        showError({ response });
      } else {
        setUpdated(response?.feature_store);
      }
    }).finally(() => setBusy(null));
  };

  const views = useMemo(() => state?.registry?.feature_views || [], [state]);
  const onDemandViews = useMemo(
    () => state?.registry?.on_demand_feature_views || [],
    [state],
  );
  const result = state?.result;

  if (!state) {
    return <Text muted>Reading the Feast registry…</Text>;
  }

  return (
    <>
      <FlexContainer alignItems="center" justifyContent="space-between">
        <Headline level={4}>{headline(state)}</Headline>
        <Button
          loading={isValidating && !busy}
          onClick={() => {
            setUpdated(null);
            mutate();
          }}
        >
          Refresh
        </Button>
      </FlexContainer>

      {state.error && (
        <Spacing mt={2}>
          {/* Not set up is a step to take, not a failure. */}
          <Text danger={state.configured}>{state.error}</Text>
          {!state.configured && (
            <Text muted>
              Then add a Python worker with Feast: mage workers new feast --template feast.
            </Text>
          )}
        </Spacing>
      )}

      {state.registry && (
        <>
          <Spacing mt={1}>
            <Text muted>
              Feast project {state.registry.project}, repository {state.repo}, worker
              {' '}{state.worker || 'found by Feast'}
              {state.registry.feast_version ? `, Feast ${state.registry.feast_version}` : ''}.
            </Text>
          </Spacing>

          <Spacing mt={3}>
            <Headline level={5}>Feature services</Headline>
            <Spacing mt={1} />
            <Table
              columnFlex={[null, null, null, 1, null]}
              columns={[
                { uuid: 'Service' },
                { uuid: 'Features' },
                { uuid: 'Entity keys' },
                { uuid: 'Against the newest saved signature' },
                { label: () => '', uuid: 'actions' },
              ]}
              rows={state.services.map(service => [
                <Text key="name" monospace>{service.name}</Text>,
                <Text key="features">{service.signature?.features?.length ?? '-'}</Text>,
                <Text key="keys" monospace small>
                  {Object.keys(service.signature?.entities || {}).join(', ')}
                </Text>,
                <div key="compared">
                  {service.error && <Text danger small>{service.error}</Text>}
                  {!service.error && !service.compared && (
                    <Text muted small>No signature saved</Text>
                  )}
                  {service.compared?.same && (
                    <Text small success>
                      Matches {service.saved?.[0]?.path}
                    </Text>
                  )}
                  {service.compared && !service.compared.same && (
                    <>
                      <Text danger small>
                        Changed since {service.saved?.[0]?.path}:
                      </Text>
                      {service.compared.differences.map(difference => (
                        <Text key={difference} small>{difference}</Text>
                      ))}
                    </>
                  )}
                  {service.compared?.notes?.map(note => (
                    <Text key={note} muted small>{note}</Text>
                  ))}
                </div>,
                <Button
                  compact
                  disabled={!!service.error}
                  key="save"
                  loading={busy === 'save_signature'}
                  onClick={() => act('save_signature', { service: service.name })}
                  small
                >
                  Save signature
                </Button>,
              ])}
            />
            <Spacing mt={1}>
              <Text muted small>
                A saved signature goes to feature_signatures/&lt;service&gt;/ in the project;
                commit it with the model trained on it.
              </Text>
            </Spacing>
          </Spacing>

          <Spacing mt={3}>
            <Headline level={5}>Feature views</Headline>
            <Spacing mt={1} />
            <Table
              columnFlex={[null, null, 1, null, null]}
              columns={[
                { uuid: 'View' },
                { uuid: 'Entity keys' },
                { uuid: 'Features' },
                { uuid: 'TTL' },
                { uuid: 'Online' },
              ]}
              rows={views.map(view => [
                <Text key="name" monospace>{view.name}</Text>,
                <Text key="keys" monospace small>
                  {view.entity_columns.map(c => c.name).join(', ')}
                </Text>,
                <Text key="features" monospace small>
                  {view.features.map(f => `${f.name} ${f.dtype}`).join(', ')}
                </Text>,
                <Text key="ttl" small>
                  {view.ttl_seconds ? `${view.ttl_seconds / 3600} h` : 'none'}
                </Text>,
                <Text key="online" small>{view.online ? 'yes' : 'no'}</Text>,
              ])}
            />
          </Spacing>

          {onDemandViews.length > 0 && (
            <Spacing mt={3}>
              <Headline level={5}>On-demand views</Headline>
              <Spacing mt={1}>
                <Text muted small>
                  Feast computes these features when they are asked for, from other views and the
                  request.
                </Text>
              </Spacing>
              <Spacing mt={1} />
              <Table
                columnFlex={[null, null, 1]}
                columns={[
                  { uuid: 'View' },
                  { uuid: 'Computed from' },
                  { uuid: 'Features' },
                ]}
                rows={onDemandViews.map(view => [
                  <Text key="name" monospace>{view.name}</Text>,
                  <Text key="sources" monospace small>{(view.sources || []).join(', ')}</Text>,
                  <Text key="features" monospace small>
                    {(view.features || []).map(f => `${f.name} ${f.dtype}`).join(', ')}
                  </Text>,
                ])}
              />
            </Spacing>
          )}

          <Spacing mt={3}>
            <Headline level={5}>Online against offline</Headline>
            <Spacing mt={1}>
              <Text muted small>
                The service&apos;s values for these entities from the online store, compared
                with the offline store now. Entity rows as CSV: the entity keys, then one row
                per entity.
              </Text>
            </Spacing>
            <Spacing mt={1}>
              <FlexContainer alignItems="flex-start">
                <Select
                  monospace
                  onChange={e => setSkewService(e.target.value)}
                  value={skewService}
                >
                  <option value="">Feature service</option>
                  {state.services.map(s => (
                    <option key={s.name} value={s.name}>{s.name}</option>
                  ))}
                </Select>
                <Spacing mr={1} />
                <TextArea
                  monospace
                  onChange={e => setEntityText(e.target.value)}
                  placeholder={'driver_id\n1001\n1002'}
                  rows={4}
                  value={entityText}
                />
                <Spacing mr={1} />
                <Button
                  disabled={!skewService || parseEntityRows(entityText).length === 0}
                  loading={busy === 'skew'}
                  onClick={() => act('skew', {
                    entity_rows: parseEntityRows(entityText),
                    service: skewService,
                  })}
                  primary
                >
                  Compare
                </Button>
              </FlexContainer>
            </Spacing>
            {result?.action === 'skew' && (
              <Spacing mt={1}>
                {result.same ? (
                  <Text success>
                    The online and offline values of {plural(result.entities, 'entity')} match.
                  </Text>
                ) : (
                  <>
                    <Text danger>
                      The stores differ for {result.service}: {result.diff?.changed || 0}{' '}
                      changed, {result.diff?.added || 0} only online,{' '}
                      {result.diff?.removed || 0} only offline.
                    </Text>
                    {Object.entries(result.diff?.columns || {}).map(([column, count]) => (
                      <Text key={column} monospace small>
                        {column}: {String(count)} rows
                      </Text>
                    ))}
                  </>
                )}
              </Spacing>
            )}
          </Spacing>

          <Spacing mt={3} mb={3}>
            <Headline level={5}>Training set</Headline>
            <Spacing mt={1}>
              <Text muted small>
                The service&apos;s features for the entity rows of a Parquet file (the entity
                keys and event_timestamp), point in time on when each feature row happened and
                when it was written.
              </Text>
            </Spacing>
            <Spacing mt={1}>
              <FlexContainer alignItems="center">
                <Select
                  monospace
                  onChange={e => setTrainingService(e.target.value)}
                  value={trainingService}
                >
                  <option value="">Feature service</option>
                  {state.services.map(s => (
                    <option key={s.name} value={s.name}>{s.name}</option>
                  ))}
                </Select>
                <Spacing mr={1} />
                <TextInput
                  monospace
                  onChange={e => setEntitiesPath(e.target.value)}
                  placeholder="data/entities.parquet"
                  value={entitiesPath}
                />
                <Spacing mr={1} />
                <TextInput
                  monospace
                  onChange={e => setOutPath(e.target.value)}
                  placeholder="data/training.parquet"
                  value={outPath}
                />
                <Spacing mr={1} />
                <Button
                  disabled={!trainingService || !entitiesPath || !outPath}
                  loading={busy === 'training_set'}
                  onClick={() => act('training_set', {
                    entities: entitiesPath,
                    out: outPath,
                    service: trainingService,
                  })}
                  primary
                >
                  Build
                </Button>
              </FlexContainer>
            </Spacing>
            {result?.action === 'training_set' && (
              <Spacing mt={1}>
                <Text>
                  Wrote {plural(result.rows, 'row')} to {result.out}.
                </Text>
                {result.rows_left_out_by_feast > 0 && (
                  <Text muted small>
                    Feast&apos;s own join leaves out {result.rows_left_out_by_feast} of these
                    rows (no value within the TTL); they are here with NULLs.
                  </Text>
                )}
                {Object.keys(result.leaked || {}).length > 0 && (
                  <>
                    <Text muted small>
                      Rows where Feast&apos;s own join would have read a value written after
                      the row&apos;s time:
                    </Text>
                    {Object.entries(result.leaked).map(([column, count]) => (
                      <Text key={column} monospace small>{column}: {String(count)}</Text>
                    ))}
                  </>
                )}
                {(result.no_written_time || []).length > 0 && (
                  <Text muted small>
                    Joined on the event time only (no written time): {
                      result.no_written_time.join(', ')}.
                  </Text>
                )}
              </Spacing>
            )}
          </Spacing>
        </>
      )}
    </>
  );
}

export default FeatureStores;
