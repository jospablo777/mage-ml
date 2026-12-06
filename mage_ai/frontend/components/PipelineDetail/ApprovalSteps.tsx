import { useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import { useError } from '@context/Error';

// A block run that waits for a person (orchestration/approvals.py).
export type BlockRunApprovalType = {
  block_uuid: string;
  id: number;
  message?: string;
  on_timeout?: 'approve' | 'reject';
  pipeline_run_id: number;
  requested_at?: string;
  status: 'pending' | 'approved' | 'rejected';
  timeout_seconds?: number;
};

type ApprovalStepsProps = {
  onDecided?: () => void;
  pipelineRunId: number;
  pipelineUUID: string;
};

function ApprovalSteps({
  onDecided,
  pipelineRunId,
  pipelineUUID,
}: ApprovalStepsProps) {
  const [showError] = useError(null, {}, [], { uuid: 'ApprovalSteps' });
  const [comments, setComments] = useState<{ [id: number]: string }>({});
  const [deciding, setDeciding] = useState<number>(null);
  const { data, mutate } = api.block_run_approvals.list(
    { pipeline_uuid: pipelineUUID },
    { refreshInterval: 5000 },
  );
  const waiting: BlockRunApprovalType[] = (data?.block_run_approvals || [])
    // The run page's id comes from the URL as text: compared strictly with the API's number,
    // no approval ever matched and the panel never showed (I-907).
    .filter((a: BlockRunApprovalType) => Number(a.pipeline_run_id) === Number(pipelineRunId));

  if (!waiting.length) {
    return null;
  }

  const decide = (approval: BlockRunApprovalType, decision: 'approve' | 'reject') => {
    setDeciding(approval.id);
    api.block_run_approvals.updateAsync(approval.id, {
      block_run_approval: { comment: comments[approval.id] || '', decision },
    }).then((response: any) => {
      if (response?.error) {
        showError({ response });
      }
      mutate();
      onDecided?.();
    }).finally(() => setDeciding(null));
  };

  return (
    <>
      <Headline level={5}>Waiting for approval</Headline>
      {waiting.map(approval => (
        <Spacing key={approval.id} mt={1}>
          <Text bold>{approval.message || `Run block ${approval.block_uuid}?`}</Text>
          <Text muted small>
            Block {approval.block_uuid} waits since {approval.requested_at}.
            {approval.timeout_seconds
              ? ` Without a decision it is ${approval.on_timeout === 'approve'
                ? 'approved' : 'rejected'} after ${Math.round(approval.timeout_seconds / 3600 * 10) / 10} h.`
              : ''}
          </Text>
          <Spacing mt={1}>
            <FlexContainer alignItems="center">
              <TextInput
                compact
                onChange={e => setComments({ ...comments, [approval.id]: e.target.value })}
                placeholder="Comment, kept with the decision"
                value={comments[approval.id] || ''}
              />
              <Spacing ml={1} />
              <Button
                compact
                loading={deciding === approval.id}
                onClick={() => decide(approval, 'approve')}
                primary
              >
                Approve
              </Button>
              <Spacing ml={1} />
              <Button
                compact
                loading={deciding === approval.id}
                onClick={() => decide(approval, 'reject')}
              >
                Reject
              </Button>
            </FlexContainer>
          </Spacing>
        </Spacing>
      ))}
    </>
  );
}

export default ApprovalSteps;
