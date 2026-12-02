import { useEffect, useMemo, useState } from 'react';

import Button from '@oracle/elements/Button';
import Checkbox from '@oracle/elements/Checkbox';
import FlexContainer from '@oracle/components/FlexContainer';
import Link from '@oracle/elements/Link';
import PipelineType from '@interfaces/PipelineType';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import { AfterRunType } from './types';
import { Close } from '@oracle/icons';
import {
  ChipCloseStyle,
  EmptyStyle,
  FlowNodeStyle,
  FlowStyle,
  PickerRowStyle,
  PickerStyle,
  PipelineRowStyle,
  SelectStyle,
  StartChipStyle,
} from './index.style';
import {
  LinkButtonStyle,
  ServiceExportType,
  ServiceStreamConnector,
  languagesOf,
  plural,
} from '@components/PipelineServiceExport';
import { Section } from './Section';
import { UNIT } from '@oracle/styles/units/spacing';
import { connectorLabel } from './utils';

const WHEN_LABELS = {
  any: 'ends',
  completed: 'completes',
  failed: 'fails',
};

// Chains of after-run triggers as paths, for the run flow: a -> b -> c.
function flowPaths(afterRuns: AfterRunType[]): { node: string; when?: string }[][] {
  const next: { [uuid: string]: AfterRunType[] } = {};
  const started = new Set<string>();
  afterRuns.forEach((a) => {
    next[a.after] = [...(next[a.after] || []), a];
    started.add(a.run);
  });
  const roots = Object.keys(next).filter(uuid => !started.has(uuid));
  const paths = [];
  const walk = (uuid: string, path: { node: string; when?: string }[], seen: Set<string>) => {
    const outgoing = next[uuid] || [];
    if (!outgoing.length || seen.has(uuid)) {
      paths.push(path);
      return;
    }
    outgoing.forEach((a) => {
      walk(a.run, [...path, { node: a.run, when: a.when }], new Set([...seen, uuid]));
    });
  };
  roots.forEach(root => walk(root, [{ node: root }], new Set()));

  return paths;
}

function StartAfter({
  onAdd,
  options,
}: {
  onAdd: (after: string, when: AfterRunType['when']) => void;
  options: string[];
}) {
  const [open, setOpen] = useState(false);
  const [after, setAfter] = useState<string>(options[0]);
  const [when, setWhen] = useState<AfterRunType['when']>('completed');

  useEffect(() => {
    if (!options.includes(after)) {
      setAfter(options[0]);
    }
  }, [after, options]);

  if (!open) {
    return (
      <LinkButtonStyle onClick={() => setOpen(true)} type="button">
        + Start after another pipeline
      </LinkButtonStyle>
    );
  }

  return (
    <FlexContainer alignItems="center" flexWrap="wrap">
      <Text muted small>After&nbsp;</Text>
      <SelectStyle aria-label="Pipeline to follow" onChange={e => setAfter(e.target.value)} value={after}>
        {options.map(o => <option key={o} value={o}>{o}</option>)}
      </SelectStyle>
      <Spacing ml={1} />
      <SelectStyle
        aria-label="Which endings"
        onChange={e => setWhen(e.target.value as AfterRunType['when'])}
        value={when}
      >
        <option value="completed">completes</option>
        <option value="failed">fails</option>
        <option value="any">ends either way</option>
      </SelectStyle>
      <Spacing ml={1} />
      <Button
        compact
        onClick={() => {
          onAdd(after, when);
          setOpen(false);
        }}
        primary
      >
        Add
      </Button>
      <Spacing ml={1} />
      <LinkButtonStyle onClick={() => setOpen(false)} type="button">Cancel</LinkButtonStyle>
    </FlexContainer>
  );
}

// The service's pipelines, how each starts (its triggers, a stream, or after another
// pipeline), and the flows the after-run triggers make.
export default function PipelinesSection({
  afterRuns,
  lastGoodCheck,
  onAddAfterRun,
  onChange,
  onDeleteAfterRun,
  pipelines,
  pipelinesAll,
  pipelinesByUUID,
}: {
  afterRuns: AfterRunType[];
  lastGoodCheck: ServiceExportType;
  onAddAfterRun: (run: string, after: string, when: AfterRunType['when']) => void;
  onChange: (pipelines: string[]) => void;
  onDeleteAfterRun: (id: number) => void;
  pipelines: string[];
  pipelinesAll: PipelineType[];
  pipelinesByUUID: { [uuid: string]: PipelineType };
}) {
  const [picking, setPicking] = useState<boolean>(false);
  const [pickSearch, setPickSearch] = useState<string>('');
  const triggersByPipeline = useMemo(() => (lastGoodCheck?.pipelines || []).reduce(
    (acc, p) => ({
      ...acc,
      [p.uuid]: p.triggers.filter(t => t.kind !== 'after_run'),
    }),
    {},
  ), [lastGoodCheck]);
  // Streams run from the service's start: no triggers, and no pipeline starts after them.
  const streamsByPipeline = useMemo(() => (lastGoodCheck?.pipelines || []).reduce(
    (acc, p) => (p.stream ? { ...acc, [p.uuid]: p.stream } : acc),
    {} as { [uuid: string]: { sinks: ServiceStreamConnector[]; source: ServiceStreamConnector } },
  ), [lastGoodCheck]);
  const candidates = pipelinesAll.filter(p => !pipelines.includes(p.uuid)
    && (!pickSearch || p.uuid.toLowerCase().includes(pickSearch.toLowerCase())));;
  const paths = flowPaths(afterRuns);

  return (
    <Section
      right={(
        <Button compact onClick={() => setPicking(prev => !prev)}>
          {picking ? 'Done adding' : 'Add pipelines'}
        </Button>
      )}
      subtitle="Each pipeline keeps its triggers. Start one after another's runs to make a flow: it adds a trigger to the pipeline, which MageML runs too."
      title="Pipelines and how they start"
    >
      {picking && (
        <Spacing mb={2}>
          <TextInput
            compact
            fullWidth
            monospace
            onChange={e => setPickSearch(e.target.value)}
            placeholder="Search pipelines to add"
            value={pickSearch}
          />
          <PickerStyle>
            {!candidates.length && (
              <Spacing p={1.5}><Text muted small>No other pipelines.</Text></Spacing>
            )}
            {candidates.map(p => (
              <PickerRowStyle
                key={p.uuid}
                onClick={() => onChange([...pipelines, p.uuid])}
              >
                <div style={{ pointerEvents: 'none' }}><Checkbox checked={false} /></div>
                <div>
                  <Text monospace small>{p.uuid}</Text>
                  <Text muted xsmall>
                    {[
                      plural(p.blocks?.length || 0, 'block'),
                      languagesOf(p.blocks || []).join(', '),
                    ].filter(Boolean).join(' · ')}
                  </Text>
                </div>
              </PickerRowStyle>
            ))}
          </PickerStyle>
        </Spacing>
      )}

      {!pipelines.length && (
        <EmptyStyle>
          <Text>A service runs one or more pipelines.</Text>
          <Spacing mt={0.5}>
            <Text muted small>
              For example one that loads raw data and computes features, and one that
              scores them with a model right after it.
            </Text>
          </Spacing>
          <Spacing mt={1.5}>
            <Button onClick={() => setPicking(true)} primary>Add pipelines</Button>
          </Spacing>
        </EmptyStyle>
      )}

      {pipelines.map((uuid) => {
        const pipeline = pipelinesByUUID[uuid];
        const ownTriggers = triggersByPipeline[uuid] || [];
        const startsAfter = afterRuns.filter(a => a.run === uuid);
        const stream = streamsByPipeline[uuid];
        const others = stream
          ? []
          : pipelines.filter(p => p !== uuid && !streamsByPipeline[p]);

        return (
          <PipelineRowStyle key={uuid}>
            <div style={{ minWidth: 0 }}>
              <Link href={`/pipelines/${uuid}/edit`} monospace>{uuid}</Link>
              <Text muted small>
                {pipeline
                  ? [
                    plural(pipeline.blocks?.length || 0, 'block'),
                    languagesOf(pipeline.blocks || []).join(', '),
                  ].filter(Boolean).join(' · ')
                  : 'Not in the project'}
              </Text>
            </div>
            <div>
              {ownTriggers.map(t => (
                <StartChipStyle key={t.name} title={t.name}>
                  {t.kind === 'time' ? `On schedule ${t.schedule}` : 'API'}
                  {t.active ? '' : ' (inactive)'}
                </StartChipStyle>
              ))}
              {stream && (
                <StartChipStyle title={`Writes to ${stream.sinks.map(connectorLabel).join(', ')}`}>
                  Stream from {connectorLabel(stream.source)}
                </StartChipStyle>
              )}
              {!stream && !ownTriggers.length && !startsAfter.length && lastGoodCheck && (
                <StartChipStyle>API calls only</StartChipStyle>
              )}
              {startsAfter.map(a => (
                <StartChipStyle
                  key={`${a.run}:${a.name}`}
                  title={a.id
                    ? 'A trigger of this pipeline: MageML runs it too'
                    : 'In the pipeline\'s triggers.yaml; edit it there'}
                >
                  After {a.after} {WHEN_LABELS[a.when] || WHEN_LABELS.completed}
                  {!a.id && <Text inline muted xsmall>&nbsp;triggers.yaml</Text>}
                  {a.id && (
                  <ChipCloseStyle
                    aria-label={`Remove: after ${a.after}`}
                    onClick={() => {
                      if (typeof window === 'undefined' || window.confirm(
                        `Delete the trigger that starts ${uuid} after ${a.after}? `
                          + 'MageML stops running it too.',
                      )) {
                        onDeleteAfterRun(a.id);
                      }
                    }}
                    type="button"
                  >
                    <Close muted size={UNIT * 1.25} />
                  </ChipCloseStyle>
                  )}
                </StartChipStyle>
              ))}
              {others.length >= 1 && (
                <StartAfter
                  onAdd={(after, when) => onAddAfterRun(uuid, after, when)}
                  options={others}
                />
              )}
            </div>
            <div>
              <Button
                compact
                iconOnly
                noBackground
                onClick={() => onChange(pipelines.filter(p => p !== uuid))}
                title={`Remove ${uuid} from the service`}
              >
                <Close muted size={UNIT * 1.5} />
              </Button>
            </div>
          </PipelineRowStyle>
        );
      })}

      {paths.length >= 1 && (
        <Spacing mt={2}>
          <Text muted small>Run flow</Text>
          {paths.map(path => (
            <FlowStyle key={path.map(p => p.node).join('>')}>
              {path.map((step, idx) => (
                <FlexContainer alignItems="center" key={`${step.node}-${idx}`}>
                  {idx > 0 && (
                    <Text muted small>
                      &nbsp;{WHEN_LABELS[step.when]} &rarr;&nbsp;
                    </Text>
                  )}
                  <FlowNodeStyle>{step.node}</FlowNodeStyle>
                </FlexContainer>
              ))}
            </FlowStyle>
          ))}
        </Spacing>
      )}
    </Section>
  );
}
