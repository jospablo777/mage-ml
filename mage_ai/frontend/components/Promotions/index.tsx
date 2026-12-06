import { useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Select from '@oracle/elements/Inputs/Select';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import { MonoStyle, TableStyle } from '@components/Workers/shared';
import { useError } from '@context/Error';

type ChangeType = { kind: 'added' | 'changed' | 'removed' | 'same'; path: string };

type PromotionType = {
  also_used_by?: { [path: string]: string[] };
  changes: ChangeType[];
  comments?: { at: string; by: string; comment: string; decision: string }[];
  decided_at?: string;
  decided_by?: string;
  diffs?: { cut_lines: number; diff: string; kind: string; path: string }[];
  id: string;
  manifest: {
    change_preview?: { [key: string]: any };
    note?: string;
    proposed_at?: string;
    proposed_by?: string;
    source_commit?: string;
    source_host?: string;
    source_project?: string;
  };
  pipeline_uuid: string;
  received_at: string;
  rolled_back_at?: string;
  status: 'pending' | 'applied' | 'rejected' | 'rolled_back';
};

type EnvironmentType = { kind: 'url' | 'path'; name: string; target: string };

const STATUS = {
  applied: 'Applied',
  pending: 'Waits for approval',
  rejected: 'Rejected',
  rolled_back: 'Rolled back',
};

function counts(changes: ChangeType[]): string {
  const found = {};
  (changes || []).forEach(({ kind }) => {
    if (kind !== 'same') {
      found[kind] = (found[kind] || 0) + 1;
    }
  });
  const parts = Object.entries(found).map(([kind, n]) => `${n} ${kind}`);

  return parts.length ? parts.join(', ') : 'no change';
}

function DiffLines({ diff }: { diff: string }) {
  return (
    <MonoStyle>
      {diff.split('\n').map((line, index) => {
        const added = line.startsWith('+') && !line.startsWith('+++');
        const removed = line.startsWith('-') && !line.startsWith('---');

        return (
          <Text
            danger={removed}
            key={`${index}`}
            monospace
            muted={!added && !removed}
            small
            success={added}
          >
            {line || ' '}
          </Text>
        );
      })}
    </MonoStyle>
  );
}

// Proposing a pipeline to an environment of environments.yaml, and the promotions this
// project received, each with its diff and the decision (orchestration/promotions.py).
function Promotions() {
  const [showError] = useError(null, {}, [], { uuid: 'Promotions' });
  const { data: environmentsData } = api.promotion_requests.list();
  const environments: EnvironmentType[] = environmentsData?.promotion_requests || [];
  const { data: pipelinesData } = api.pipelines.list(
    { _limit: 1000 }, {}, { pauseFetch: !environments.length },
  );
  const pipelines: string[] = (pipelinesData?.pipelines || []).map(p => p.uuid);
  const [pipeline, setPipeline] = useState<string>('');
  const [environment, setEnvironment] = useState<string>('');
  const [note, setNote] = useState<string>('');
  const [sending, setSending] = useState<boolean>(false);
  const [sent, setSent] = useState<string>(null);

  const { data, mutate } = api.promotions.list({}, { refreshInterval: 10000 });
  const received: PromotionType[] = data?.promotions;
  const [selected, setSelected] = useState<string>(null);
  const { data: detailData, mutate: mutateDetail } = api.promotions.detail(
    selected, {}, {}, { pauseFetch: !selected },
  );
  const detail: PromotionType = selected ? detailData?.promotion : null;
  const [comment, setComment] = useState<string>('');
  const [deciding, setDeciding] = useState<string>(null);

  const propose = () => {
    setSending(true);
    setSent(null);
    api.promotion_requests.create({
      promotion_request: {
        environment: environment || environments[0]?.name,
        note,
        pipeline_uuid: pipeline || pipelines[0],
      },
    }).then((response: any) => {
      if (response?.error) {
        showError({ response });
        return;
      }
      const promotion = response?.promotion_request?.promotion;
      setSent(promotion?.status === 'applied'
        ? `Applied in ${response.promotion_request.environment} (promotion ${promotion.id}).`
        : `Sent to ${response.promotion_request.environment}: promotion ${promotion?.id} waits `
          + 'for an approval there.');
      setNote('');
      mutate();
    }).finally(() => setSending(false));
  };

  const decide = (decision: 'approve' | 'reject' | 'rollback') => {
    setDeciding(decision);
    api.promotions.updateAsync(selected, { promotion: { comment, decision } })
      .then((response: any) => {
        if (response?.error) {
          showError({ response });
        }
        setComment('');
        mutate();
        mutateDetail();
      }).finally(() => setDeciding(null));
  };

  if (!received) {
    return <Spinner />;
  }
  const waiting = received.filter(p => p.status === 'pending').length;

  return (
    <>
      <Text bold xlarge>
        {waiting
          ? `${waiting} promotion${waiting === 1 ? '' : 's'} wait${waiting === 1 ? 's' : ''} for approval`
          : received.length ? 'No promotion waits for approval' : 'No promotion was received'}
      </Text>
      <Text muted small>
        A pipeline promoted from another environment arrives here with its diff. Approving it
        writes its files over this project&apos;s; rolling it back writes the old ones again.
      </Text>

      {environments.length > 0 && (
        <Spacing mt={3}>
          <Headline level={5}>Promote a pipeline from this project</Headline>
          <Spacing mt={1}>
            <FlexContainer alignItems="center">
              <Select
                aria-label="Pipeline"
                compact
                onChange={e => setPipeline(e.target.value)}
                value={pipeline || pipelines[0] || ''}
              >
                {pipelines.map(uuid => <option key={uuid} value={uuid}>{uuid}</option>)}
              </Select>
              <Spacing ml={1} />
              <Text small>to</Text>
              <Spacing ml={1} />
              <Select
                aria-label="Environment"
                compact
                onChange={e => setEnvironment(e.target.value)}
                value={environment || environments[0].name}
              >
                {environments.map(env => (
                  <option key={env.name} value={env.name}>{env.name}</option>
                ))}
              </Select>
              <Spacing ml={1} />
              <TextInput
                compact
                onChange={e => setNote(e.target.value)}
                placeholder="What changes, for whoever approves it"
                value={note}
              />
              <Spacing ml={1} />
              <Button compact disabled={!pipelines.length} loading={sending} onClick={propose} primary>
                Promote
              </Button>
            </FlexContainer>
          </Spacing>
          {sent && <Spacing mt={1}><Text small success>{sent}</Text></Spacing>}
        </Spacing>
      )}

      {received.length > 0 && (
        <Spacing mt={3}>
          <Headline level={5}>Received</Headline>
          <TableStyle aria-label="Promotions">
            <thead>
              <tr>
                <th>Promotion</th>
                <th>Pipeline</th>
                <th>State</th>
                <th>From</th>
                <th>Changes</th>
              </tr>
            </thead>
            <tbody>
              {received.map(promotion => (
                <tr
                  key={promotion.id}
                  onClick={() => setSelected(promotion.id === selected ? null : promotion.id)}
                  style={{ cursor: 'pointer' }}
                >
                  <td><MonoStyle>{promotion.id}</MonoStyle></td>
                  <td><Text small>{promotion.pipeline_uuid}</Text></td>
                  <td>
                    <Text danger={promotion.status === 'rejected'} small>
                      {STATUS[promotion.status] || promotion.status}
                    </Text>
                  </td>
                  <td>
                    <Text small>
                      {promotion.manifest?.source_project} by {promotion.manifest?.proposed_by}
                    </Text>
                    {promotion.manifest?.note && (
                      <Text muted xsmall>{promotion.manifest.note}</Text>
                    )}
                  </td>
                  <td><Text small>{counts(promotion.changes)}</Text></td>
                </tr>
              ))}
            </tbody>
          </TableStyle>
        </Spacing>
      )}

      {selected && !detail && <Spacing mt={2}><Spinner /></Spacing>}
      {detail && (
        <Spacing mt={3}>
          <Headline level={5}>
            {detail.pipeline_uuid}: {STATUS[detail.status] || detail.status}
          </Headline>
          <Text muted small>
            Proposed {detail.manifest?.proposed_at} by {detail.manifest?.proposed_by} from
            {' '}{detail.manifest?.source_project} ({detail.manifest?.source_host})
            {detail.manifest?.source_commit ? `, commit ${detail.manifest.source_commit.slice(0, 9)}` : ''}.
            {detail.decided_by ? ` Decided by ${detail.decided_by} ${detail.decided_at}.` : ''}
          </Text>
          {detail.manifest?.change_preview && (
            <Text small>
              The source&apos;s newest change preview: {detail.manifest.change_preview.status}
              {detail.manifest.change_preview.created_at
                ? ` (${detail.manifest.change_preview.created_at})` : ''}.
            </Text>
          )}
          {Object.entries(detail.also_used_by || {}).map(([path, users]) => (
            <Text key={path} small warning>
              {path} is also used by {users.join(', ')} here: approving changes them too.
            </Text>
          ))}
          {(detail.comments || []).map(c => (
            <Text key={`${c.at}${c.by}`} muted small>{c.by} ({c.decision}): {c.comment}</Text>
          ))}

          {(detail.status === 'pending' || detail.status === 'applied') && (
            <Spacing mt={1}>
              <FlexContainer alignItems="center">
                <TextInput
                  compact
                  onChange={e => setComment(e.target.value)}
                  placeholder="Comment, kept with the decision"
                  value={comment}
                />
                <Spacing ml={1} />
                {detail.status === 'pending' ? (
                  <>
                    <Button compact loading={deciding === 'approve'} onClick={() => decide('approve')} primary>
                      Approve
                    </Button>
                    <Spacing ml={1} />
                    <Button compact loading={deciding === 'reject'} onClick={() => decide('reject')}>
                      Reject
                    </Button>
                  </>
                ) : (
                  <Button compact loading={deciding === 'rollback'} onClick={() => decide('rollback')}>
                    Roll back
                  </Button>
                )}
              </FlexContainer>
            </Spacing>
          )}

          {(detail.diffs || []).map(found => (
            <Spacing key={found.path} mt={2}>
              <Text bold small>{found.path} ({found.kind})</Text>
              <DiffLines diff={found.diff} />
              {found.cut_lines > 0 && (
                <Text muted xsmall>{found.cut_lines} more lines of this diff not shown.</Text>
              )}
            </Spacing>
          ))}
        </Spacing>
      )}
    </>
  );
}

export default Promotions;
