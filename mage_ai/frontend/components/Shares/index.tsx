import { useRouter } from 'next/router';
import { useEffect, useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import TextInput from '@oracle/elements/Inputs/TextInput';
import api from '@api';
import { MonoStyle, TableStyle } from '@components/Workers/shared';

type ShareTableType = {
  dataset: string;
  name: string;
  problem?: string;
  schema: string;
  version?: number;
};

type RecipientType = {
  expires?: string;
  name: string;
  tokens: number;
};

type ShareType = {
  name: string;
  recipients: RecipientType[];
  tables: ShareTableType[];
};

type MadeType = {
  profile: any;
  recipient: string;
  share: string;
};

function headline(shares: ShareType[]): string {
  if (!shares.length) {
    return 'No shares yet';
  }
  const holding = shares.reduce(
    (sum, share) => sum + share.recipients.filter(r => r.tokens > 0).length, 0,
  );
  const broken = shares.reduce(
    (sum, share) => sum + share.tables.filter(t => t.problem).length, 0,
  );

  return `${shares.length} share${shares.length === 1 ? '' : 's'}, ${holding} recipient`
    + `${holding === 1 ? '' : 's'} with a token`
    + (broken ? `, ${broken} table${broken === 1 ? '' : 's'} not readable` : '');
}

function day(value?: string): string {
  return value ? value.slice(0, 10) : '-';
}

const EXAMPLE = `shares:
  - name: partners
    tables:
      - dataset: customer_sales
    recipients: [acme]`;

// Delta Sharing (data_preparation/sharing.py): shares.yaml lists the shares; here admins see
// each share's tables and recipients, make a recipient's token (its profile file is shown
// once) and revoke tokens.
function Shares() {
  const router = useRouter();
  const { data, mutate } = api.data_shares.list({}, { refreshInterval: 10000 });
  const shares: ShareType[] = data?.data_shares;
  const refused = data?.error;
  const [endpoint, setEndpoint] = useState<string>('');
  const [made, setMade] = useState<MadeType>(null);
  const [problem, setProblem] = useState<string>(null);
  const [working, setWorking] = useState<string>(null);

  useEffect(() => {
    if (typeof window !== 'undefined' && !endpoint) {
      setEndpoint(`${window.location.origin}${router.basePath || ''}/delta-sharing`);
    }
  }, [endpoint, router.basePath]);

  const act = (share: string, recipient: string, action: 'token' | 'revoke') => {
    setWorking(`${share}/${recipient}/${action}`);
    setProblem(null);
    if (action === 'token') {
      setMade(null);
    }
    api.data_shares.updateAsync(share, {
      data_share: action === 'token' ? { action, endpoint, recipient } : { action, recipient },
    })
      .then((response: any) => {
        if (response?.error) {
          setProblem(response.error.message || 'The change was refused.');
        } else if (action === 'token') {
          setMade({ profile: response?.data_share?.result?.profile, recipient, share });
        }
        mutate();
      })
      .finally(() => setWorking(null));
  };

  if (refused) {
    return (
      <Text bold large>
        {refused.code === 403
          ? 'Shares are managed by admins and owners: a token grants its recipient data'
          : refused.message}
      </Text>
    );
  }
  if (!shares) {
    return <Spinner />;
  }

  const profileText = made?.profile ? JSON.stringify(made.profile, null, 2) : null;

  return (
    <>
      <Text bold xlarge>{headline(shares)}</Text>
      <Text muted small>
        Recipients read a share&apos;s tables with any Delta Sharing client, from the profile
        file of their token. Shares are listed in shares.yaml.
      </Text>

      {!shares.length && (
        <Spacing mt={2}>
          <MonoStyle>
            {EXAMPLE.split('\n').map(line => (
              <Text key={line} monospace small>{line}</Text>
            ))}
          </MonoStyle>
        </Spacing>
      )}

      {shares.length > 0 && (
        <Spacing mt={2}>
          <Text muted small>Address recipients reach, in each new profile</Text>
          <TextInput
            compact
            fullWidth
            monospace
            onChange={e => setEndpoint(e.target.value)}
            value={endpoint}
          />
        </Spacing>
      )}

      {problem && (
        <Spacing mt={2}>
          <Text danger>{problem}</Text>
        </Spacing>
      )}

      {profileText && (
        <Spacing mt={2}>
          <Text bold>
            Profile of {made.recipient} on {made.share}: send it privately; it is not shown again
          </Text>
          <MonoStyle>
            <Text monospace preWrap small>{profileText}</Text>
          </MonoStyle>
          <Spacing mt={1}>
            <FlexContainer>
              <Button
                compact
                onClick={() => navigator?.clipboard?.writeText(profileText)}
              >
                Copy
              </Button>
              <Spacing mr={1} />
              <Button
                compact
                onClick={() => {
                  const link = document.createElement('a');
                  link.href = URL.createObjectURL(
                    new Blob([`${profileText}\n`], { type: 'application/json' }),
                  );
                  link.download = `${made.recipient}.share`;
                  link.click();
                  URL.revokeObjectURL(link.href);
                }}
              >
                Download {made.recipient}.share
              </Button>
              <Spacing mr={1} />
              <Button compact onClick={() => setMade(null)}>Done</Button>
            </FlexContainer>
          </Spacing>
        </Spacing>
      )}

      {shares.map(share => (
        <Spacing key={share.name} mt={4}>
          <Text bold large>{share.name}</Text>
          <TableStyle>
            <thead>
              <tr>
                {['Table', 'Dataset', 'Recipients read'].map(label => (
                  <th key={label}><Text bold muted small>{label}</Text></th>
                ))}
              </tr>
            </thead>
            <tbody>
              {share.tables.map(table => (
                <tr key={`${table.schema}.${table.name}`}>
                  <td><Text monospace small>{table.schema}.{table.name}</Text></td>
                  <td><Text monospace small>{table.dataset}</Text></td>
                  <td>
                    {table.problem
                      ? <Text danger small>{table.problem}</Text>
                      : <Text small>version {table.version}</Text>}
                  </td>
                </tr>
              ))}
            </tbody>
          </TableStyle>

          <Spacing mt={2}>
            <TableStyle>
              <thead>
                <tr>
                  {['Recipient', 'Tokens', 'Until', ''].map(label => (
                    <th key={label || 'actions'}><Text bold muted small>{label}</Text></th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {share.recipients.map(recipient => (
                  <tr key={recipient.name}>
                    <td><Text monospace small>{recipient.name}</Text></td>
                    <td><Text small>{recipient.tokens}</Text></td>
                    <td><Text small>{day(recipient.expires)}</Text></td>
                    <td>
                      <FlexContainer>
                        <Button
                          compact
                          loading={working === `${share.name}/${recipient.name}/token`}
                          onClick={() => act(share.name, recipient.name, 'token')}
                        >
                          New token
                        </Button>
                        {recipient.tokens > 0 && (
                          <>
                            <Spacing mr={1} />
                            <Button
                              compact
                              loading={working === `${share.name}/${recipient.name}/revoke`}
                              onClick={() => {
                                if (window.confirm(
                                  `Revoke every token of ${recipient.name} on ${share.name}?`,
                                )) {
                                  act(share.name, recipient.name, 'revoke');
                                }
                              }}
                            >
                              Revoke
                            </Button>
                          </>
                        )}
                      </FlexContainer>
                    </td>
                  </tr>
                ))}
              </tbody>
            </TableStyle>
          </Spacing>
        </Spacing>
      ))}
    </>
  );
}

export default Shares;
