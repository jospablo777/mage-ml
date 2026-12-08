import styled from 'styled-components';
import { useMemo, useState } from 'react';

import Headline from '@oracle/elements/Headline';
import Spacing from '@oracle/elements/Spacing';
import Table from '@components/shared/Table';
import Text from '@oracle/elements/Text';
import api from '@api';
import { UNIT } from '@oracle/styles/units/spacing';
import { isLightTheme } from '@oracle/styles/themes/mode';
import useNarrowScreen from '@utils/hooks/useNarrowScreen';

// A run's timeline (orchestration/run_timeline.py): per block, the time it waited for the
// scheduler, sat in the queue and ran.
type TimelineBlockType = {
  block_uuid: string;
  completed_at?: string;
  id: number;
  queued_at?: string;
  queued_seconds?: number;
  ready_at?: string;
  running_seconds?: number;
  started_at?: string;
  status: string;
  waiting_reason?: string;
  waiting_seconds?: number;
};

type TimelineType = {
  blocks: TimelineBlockType[];
  completed_at?: string;
  duration_seconds?: number;
  idle_seconds?: number;
  longest_wait_block?: string;
  slowest_block?: string;
  start_wait_seconds?: number;
  started_at?: string;
  status: string;
  totals: { queued_seconds: number; running_seconds: number; waiting_seconds: number };
};

type Phase = 'waiting' | 'queued' | 'running';

const PHASES: { key: Phase; label: string }[] = [
  { key: 'waiting', label: 'Waiting for the scheduler' },
  { key: 'queued', label: 'Queued for a worker' },
  { key: 'running', label: 'Running' },
];

// Categorical slots 1 to 3, validated in both modes (all pairs): blue, orange, aqua.
const COLORS: { [mode: string]: { [phase in Phase]: string } } = {
  dark: { queued: '#e76624', running: '#00a888', waiting: '#338ced' },
  light: { queued: '#f47230', running: '#00b894', waiting: '#257de0' },
};

const BAR_HEIGHT = 12;
const ROW_HEIGHT = 28;
const LABEL_WIDTH = 30 * UNIT;
// On a phone the names get less room, so the bars and their scale have some (G9).
const LABEL_WIDTH_NARROW = 12 * UNIT;
const GAP = 2;

export function shortDuration(seconds?: number | null): string {
  if (seconds === null || typeof seconds === 'undefined') {
    return '';
  }
  if (seconds < 60) {
    return `${seconds.toFixed(1)} s`;
  }
  if (seconds < 3600) {
    return `${(seconds / 60).toFixed(1)} min`;
  }
  return `${(seconds / 3600).toFixed(1)} h`;
}

const TrackStyle = styled.div`
  flex: 1;
  height: ${ROW_HEIGHT}px;
  position: relative;
`;

const GridLineStyle = styled.div<{ left: number }>`
  bottom: 0;
  left: ${props => props.left}%;
  position: absolute;
  top: 0;
  width: 1px;

  ${props => `
    background-color: ${props.theme.borders?.light};
  `}
`;

const SegmentStyle = styled.div<{
  color: string;
  first: boolean;
  last: boolean;
  left: number;
  lifted: boolean;
  width: number;
}>`
  height: ${BAR_HEIGHT}px;
  left: calc(${props => props.left}% + ${props => (props.first ? 0 : GAP)}px);
  position: absolute;
  top: ${(ROW_HEIGHT - BAR_HEIGHT) / 2}px;
  width: max(calc(${props => props.width}% - ${props => (props.first ? 0 : GAP)}px), 2px);
  background-color: ${props => props.color};
  border-radius: ${props => `${props.first ? 4 : 0}px ${props.last ? 4 : 0}px ${props.last ? 4 : 0}px ${props.first ? 4 : 0}px`};
  filter: ${props => (props.lifted ? 'brightness(1.15)' : 'none')};
`;

const RowStyle = styled.div`
  align-items: center;
  display: flex;
  outline: none;
  position: relative;

  &:focus-visible {
    ${props => `
      box-shadow: 0 0 0 1px ${props.theme.borders?.contrast};
    `}
  }
`;

const TooltipStyle = styled.div<{ labelWidth?: number; left: number }>`
  border-radius: 4px;
  left: calc(${props => props.labelWidth ?? LABEL_WIDTH}px + ${props => props.left}%);
  padding: ${UNIT}px;
  pointer-events: none;
  position: absolute;
  top: ${ROW_HEIGHT}px;
  white-space: nowrap;
  z-index: 2;

  ${props => `
    background-color: ${props.theme.background?.popup || props.theme.background?.panel};
    border: 1px solid ${props.theme.borders?.light};
  `}
`;

const SwatchStyle = styled.span<{ color: string }>`
  border-radius: 2px;
  display: inline-block;
  height: ${BAR_HEIGHT}px;
  margin-right: ${UNIT / 2}px;
  vertical-align: middle;
  width: ${BAR_HEIGHT}px;
  background-color: ${props => props.color};
`;

const KeyStyle = styled.span<{ color: string }>`
  display: inline-block;
  height: 2px;
  margin-right: ${UNIT / 2}px;
  vertical-align: middle;
  width: ${UNIT * 1.5}px;
  background-color: ${props => props.color};
`;

function headline(timeline: TimelineType): string {
  const { duration_seconds: duration, idle_seconds: idle, totals } = timeline;
  const waited = (totals?.waiting_seconds || 0) + (totals?.queued_seconds || 0);
  if (!duration) {
    return 'The run has not started';
  }
  if (waited > (totals?.running_seconds || 0)) {
    return `Blocks waited longer than they ran: ${shortDuration(waited)} waiting, `
      + `${shortDuration(totals.running_seconds)} running`
      + (timeline.longest_wait_block ? `; ${timeline.longest_wait_block} waited longest` : '');
  }
  return `Blocks ran ${shortDuration(totals.running_seconds)} and waited `
    + `${shortDuration(waited)}`
    + (timeline.slowest_block ? `; ${timeline.slowest_block} ran longest` : '')
    + (idle ? `; no block ran for ${shortDuration(idle)}` : '');
}

type RunTimelineProps = {
  pipelineRunId: number;
  running?: boolean;
};

function RunTimeline({ pipelineRunId, running }: RunTimelineProps) {
  const narrow = useNarrowScreen();
  const labelWidth = narrow ? LABEL_WIDTH_NARROW : LABEL_WIDTH;
  const [hovered, setHovered] = useState<number>(null);
  const { data } = api.pipeline_run_timelines.detail(
    pipelineRunId,
    {},
    { refreshInterval: running ? 3000 : null },
  );
  const timeline: TimelineType = data?.pipeline_run_timeline;
  const colors = COLORS[isLightTheme() ? 'light' : 'dark'];

  const scale = useMemo(() => {
    if (!timeline?.started_at) {
      return null;
    }
    const start = Date.parse(timeline.started_at);
    const ends = (timeline.blocks || [])
      .flatMap(b => [b.completed_at, b.started_at, b.queued_at])
      .filter(Boolean)
      .map(v => Date.parse(v));
    const end = Math.max(
      timeline.completed_at ? Date.parse(timeline.completed_at) : Date.now(),
      ...ends,
    );
    const span = Math.max(end - start, 1);
    return {
      at: (iso?: string) => (iso ? ((Date.parse(iso) - start) / span) * 100 : null),
      seconds: span / 1000,
      start,
    };
  }, [timeline]);

  if (!timeline?.blocks?.length || !scale) {
    return null;
  }

  // Five labels overlapped on a phone's narrow scale; three fit.
  const ticks = (narrow ? [0, 0.5, 1] : [0, 0.25, 0.5, 0.75, 1]).map(share => ({
    label: share === 0 ? '0 s' : shortDuration(share * scale.seconds),
    left: share * 100,
  }));

  const segmentsOf = (block: TimelineBlockType) => {
    const nowIso = new Date(scale.start + scale.seconds * 1000).toISOString();
    const spans: { end: string; phase: Phase; start: string }[] = [];
    if (block.ready_at && (block.queued_at || block.started_at || !block.completed_at)) {
      spans.push({ end: block.queued_at || block.started_at || nowIso, phase: 'waiting',
        start: block.ready_at });
    }
    if (block.queued_at) {
      spans.push({ end: block.started_at || nowIso, phase: 'queued', start: block.queued_at });
    }
    if (block.started_at) {
      spans.push({ end: block.completed_at || nowIso, phase: 'running',
        start: block.started_at });
    }
    return spans
      .map(span => ({
        ...span,
        left: scale.at(span.start),
        width: scale.at(span.end) - scale.at(span.start),
      }))
      .filter(span => span.width > 0);
  };

  return (
    <>
      <Headline level={5}>
        {headline(timeline)}
      </Headline>
      <Spacing mt={1} />
      <Text muted small>
        {timeline.start_wait_seconds
          ? `The run started ${shortDuration(timeline.start_wait_seconds)} after it was created. `
          : ''}
        Waiting: upstream blocks were done but the scheduler held the block (resources,
        concurrency, an approval). Queued: handed to a worker, not started yet.
      </Text>

      <Spacing mt={1}>
        {PHASES.map(({ key, label }) => (
          <span key={key} style={{ marginRight: UNIT * 2 }}>
            <SwatchStyle color={colors[key]} />
            <Text inline small>{label}</Text>
          </span>
        ))}
      </Spacing>

      <Spacing mt={1}>
        <div style={{ display: 'flex' }}>
          <div style={{ flexShrink: 0, width: labelWidth }} />
          <TrackStyle style={{ height: 2 * UNIT }}>
            {ticks.map(tick => (
              <div
                key={tick.left}
                style={{
                  left: `${tick.left}%`,
                  position: 'absolute',
                  whiteSpace: 'nowrap',
                  transform: tick.left === 100 ? 'translateX(-100%)'
                    : tick.left === 0 ? 'none' : 'translateX(-50%)',
                }}
              >
                <Text muted xsmall>{tick.label}</Text>
              </div>
            ))}
          </TrackStyle>
        </div>

        {timeline.blocks.map((block) => {
          const segments = segmentsOf(block);
          const isHovered = hovered === block.id;
          return (
            <RowStyle
              aria-label={`${block.block_uuid}: waited ${shortDuration(block.waiting_seconds) || 'none'}, `
                + `queued ${shortDuration(block.queued_seconds) || 'none'}, `
                + `ran ${shortDuration(block.running_seconds) || 'not yet'}`}
              key={block.id}
              onBlur={() => setHovered(null)}
              onFocus={() => setHovered(block.id)}
              onMouseEnter={() => setHovered(block.id)}
              onMouseLeave={() => setHovered(null)}
              tabIndex={0}
            >
              <div style={{ flexShrink: 0, overflow: 'hidden', paddingRight: UNIT, width: labelWidth }}>
                <Text monospace noWrapping small title={block.block_uuid}>
                  {block.block_uuid}
                </Text>
              </div>
              <TrackStyle>
                {ticks.map(tick => <GridLineStyle key={tick.left} left={tick.left} />)}
                {segments.map((segment, idx) => (
                  <SegmentStyle
                    color={colors[segment.phase]}
                    first={idx === 0}
                    key={segment.phase}
                    last={idx === segments.length - 1}
                    left={segment.left}
                    lifted={isHovered}
                    width={segment.width}
                  />
                ))}
              </TrackStyle>
              {isHovered && (
                <TooltipStyle labelWidth={labelWidth} left={Math.min(segments[0]?.left || 0, 60)}>
                  <Text monospace small>{block.block_uuid} ({block.status})</Text>
                  {PHASES.map(({ key, label }) => {
                    const value = block[`${key}_seconds`];
                    if (value === null || typeof value === 'undefined') {
                      return null;
                    }
                    return (
                      <div key={key}>
                        <KeyStyle color={colors[key]} />
                        <Text bold inline small>{shortDuration(value)}</Text>
                        <Text inline muted small>
                          {' '}{label.toLowerCase()}
                          {key === 'waiting' && block.waiting_reason
                            ? `: ${block.waiting_reason}` : ''}
                        </Text>
                      </div>
                    );
                  })}
                </TooltipStyle>
              )}
            </RowStyle>
          );
        })}
      </Spacing>

      <Spacing mt={2}>
        <Table
          columnFlex={[1, null, null, null, null, 1]}
          columns={[
            { uuid: 'Block' },
            { uuid: 'Status' },
            { uuid: 'Waited' },
            { uuid: 'Queued' },
            { uuid: 'Ran' },
            { uuid: 'Waited for' },
          ]}
          rows={timeline.blocks.map(block => [
            <Text key="block" monospace small>{block.block_uuid}</Text>,
            <Text key="status" small>{block.status}</Text>,
            <Text key="waiting" small>{shortDuration(block.waiting_seconds)}</Text>,
            <Text key="queued" small>{shortDuration(block.queued_seconds)}</Text>,
            <Text key="running" small>{shortDuration(block.running_seconds)}</Text>,
            <Text key="reason" muted small>{block.waiting_reason || ''}</Text>,
          ])}
        />
      </Spacing>
    </>
  );
}

export default RunTimeline;
