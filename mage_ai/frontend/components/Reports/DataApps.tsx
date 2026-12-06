import { useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Link from '@oracle/elements/Link';
import Spacing from '@oracle/elements/Spacing';
import Text from '@oracle/elements/Text';
import api from '@api';
import { MonoStyle, TableStyle } from '@components/Workers/shared';
import { getHost } from '@api/utils/url';
import { useError } from '@context/Error';

type DataAppType = {
  error?: string;
  framework?: 'streamlit' | 'dash' | 'shiny';
  idle_minutes?: number;
  installed?: boolean;
  last_used?: number;
  log?: string;
  name: string;
  path?: string;
  role?: 'viewer' | 'editor' | 'admin';
  sessions?: number;
  started_at?: number;
  state?: 'running' | 'stopped';
  title?: string;
};

const FRAMEWORKS = {
  dash: 'Dash',
  shiny: 'Shiny',
  streamlit: 'Streamlit',
};

// Seconds since the epoch as 15:37 UTC.
function utcTime(seconds?: number): string {
  return seconds ? `${new Date(seconds * 1000).toISOString().slice(11, 16)} UTC` : '';
}

function appUrl(name: string): string {
  return `${getHost()}/apps/${name}/`;
}

function State({ app }: { app: DataAppType }) {
  if (app.error) {
    return <Text danger small>{app.error}</Text>;
  }
  if (!app.installed) {
    return (
      <Text small warning>
        {FRAMEWORKS[app.framework]} is not installed on this server (mage-ml[apps])
      </Text>
    );
  }
  if (app.state === 'running') {
    const sessions = app.sessions || 0;

    return (
      <Text small success>
        Running since {utcTime(app.started_at)}
        {sessions ? `, ${sessions} open session${sessions === 1 ? '' : 's'}` : ''}
      </Text>
    );
  }

  return (
    <Text muted small>
      Stopped: starts when opened{app.idle_minutes ? `, stops after ${app.idle_minutes} idle minutes` : ''}
    </Text>
  );
}

// Streamlit, Dash and Shiny apps in apps/<name>/, served by this server at /apps/<name>/
// (mage_ai/apps/data_apps.py).
function DataApps() {
  const [showError] = useError(null, {}, [], { uuid: 'DataApps' });
  const { data, mutate } = api.data_apps.list({}, { refreshInterval: 5000 });
  const apps: DataAppType[] = data?.data_apps;
  const [selected, setSelected] = useState<string>(null);
  const { data: detailData, mutate: mutateDetail } = api.data_apps.detail(
    selected, {}, { refreshInterval: 5000 }, { pauseFetch: !selected },
  );
  const detail: DataAppType = selected ? detailData?.data_app : null;
  const [acting, setActing] = useState<string>(null);

  const act = (name: string, action: 'stop' | 'restart') => {
    setActing(`${name}:${action}`);
    api.data_apps.updateAsync(name, { data_app: { action } })
      .then((response: any) => {
        if (response?.error) {
          showError({ response });
        }
        mutate();
        mutateDetail();
      })
      .finally(() => setActing(null));
  };

  if (!apps) {
    return null;
  }
  if (!apps.length) {
    return (
      <Text muted small>
        No apps yet: a Streamlit, Dash or Shiny app in apps/&lt;name&gt;/ with an app.yaml
        is served here.
      </Text>
    );
  }
  const running = apps.filter(a => a.state === 'running').length;

  return (
    <>
      <Headline level={4}>
        {apps.length} app{apps.length === 1 ? '' : 's'}, {running ? `${running} running` : 'none running'}
      </Headline>
      <TableStyle aria-label="Apps">
        <thead>
          <tr>
            <th>App</th>
            <th>Framework</th>
            <th>Read by</th>
            <th>State</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {apps.map(app => (
            <tr
              key={app.name}
              onClick={() => setSelected(app.name === selected ? null : app.name)}
              style={{ cursor: 'pointer' }}
            >
              <td>
                <Text small>{app.title || app.name}</Text>
                <Text monospace muted xsmall>{app.name}</Text>
              </td>
              <td><Text small>{FRAMEWORKS[app.framework] || ''}</Text></td>
              <td><Text small>{app.role ? `${app.role} and up` : ''}</Text></td>
              <td><State app={app} /></td>
              <td onClick={e => e.stopPropagation()}>
                {!app.error && app.installed && (
                  <FlexContainer alignItems="center">
                    <Link href={appUrl(app.name)} openNewWindow small>Open</Link>
                    {app.state === 'running' && (
                      <>
                        <Spacing ml={2} />
                        <Button
                          compact
                          loading={acting === `${app.name}:restart`}
                          onClick={() => act(app.name, 'restart')}
                        >
                          Restart
                        </Button>
                        <Spacing ml={1} />
                        <Button
                          compact
                          loading={acting === `${app.name}:stop`}
                          onClick={() => act(app.name, 'stop')}
                        >
                          Stop
                        </Button>
                      </>
                    )}
                  </FlexContainer>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </TableStyle>
      {detail?.log && (
        <Spacing mt={2}>
          <Text bold small>Output of {detail.title || detail.name}</Text>
          <MonoStyle>
            {detail.log.split('\n').slice(-80).map((line, index) => (
              <Text key={`${index}`} monospace small>{line || ' '}</Text>
            ))}
          </MonoStyle>
        </Spacing>
      )}
    </>
  );
}

export default DataApps;
