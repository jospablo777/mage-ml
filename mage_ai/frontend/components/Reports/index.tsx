import { useState } from 'react';

import Button from '@oracle/elements/Button';
import FlexContainer from '@oracle/components/FlexContainer';
import Headline from '@oracle/elements/Headline';
import Link from '@oracle/elements/Link';
import Spacing from '@oracle/elements/Spacing';
import Spinner from '@oracle/components/Spinner';
import Text from '@oracle/elements/Text';
import api from '@api';
import { MonoStyle, TableStyle } from '@components/Workers/shared';
import { getHost } from '@api/utils/url';
import { useError } from '@context/Error';

type RenderType = {
  email?: string;
  error?: string;
  finished_at?: string;
  id: string;
  seconds?: number;
  started_at: string;
  status: 'running' | 'succeeded' | 'failed';
  trigger?: string;
};

type ReportType = {
  after?: string[];
  error?: string;
  kind?: 'notebook' | 'python' | 'quarto';
  latest?: RenderType;
  name: string;
  recipients?: string[];
  rendering?: boolean;
  renders?: RenderType[];
  role?: 'viewer' | 'editor' | 'admin';
  schedule?: string;
  title?: string;
};

const EXAMPLE = `reports/daily_sales/report.yaml
  kind: python              # report.py with "# %%" cells,
                            # or notebook (report.ipynb), quarto (report.qmd)
  title: Daily sales
  schedule: "0 7 * * *"     # cron, UTC
  after: [sales_daily]      # after a completed run
  recipients: [ana@example.com]
  role: viewer`;

const KIND_NAMES = {
  notebook: 'notebook',
  python: 'Python file',
  quarto: 'Quarto document',
};

function renderUrl(name: string, id: string = 'latest'): string {
  return `${getHost()}/reports/${name}/${id}`;
}

function when(report: ReportType): string {
  const parts = [];
  if (report.schedule) {
    parts.push(`schedule ${report.schedule} (UTC)`);
  }
  if (report.after?.length) {
    parts.push(`after ${report.after.join(', ')}`);
  }

  return parts.length ? parts.join('; ') : 'on request';
}

function plural(count: number, word: string): string {
  return `${count} ${word}${count === 1 ? '' : 's'}`;
}

// 2026-12-06T15:37:15+00:00 as 2026-12-06 15:37 UTC: renders are timed in UTC.
function utc(text?: string): string {
  return text ? `${text.slice(0, 10)} ${text.slice(11, 16)} UTC` : '';
}

function headline(reports: ReportType[]): string {
  if (!reports.length) {
    return 'No reports yet';
  }
  const failing = reports.filter(r => !r.error && r.latest?.status === 'failed').length;
  const broken = reports.filter(r => r.error).length;
  const parts = [];
  if (failing) {
    parts.push(`${failing} failed ${failing === 1 ? 'its' : 'their'} last render`);
  }
  if (broken) {
    parts.push(`${broken} ${broken === 1 ? 'has' : 'have'} wrong settings`);
  }

  return parts.length
    ? `${plural(reports.length, 'report')}: ${parts.join(', ')}`
    : `${plural(reports.length, 'report')}, none failing`;
}

function lastLine(text: string): string {
  const lines = (text || '').trim().split('\n');

  return lines[lines.length - 1];
}

function RenderState({ render, rendering }: { render?: RenderType; rendering?: boolean }) {
  if (rendering || render?.status === 'running') {
    return <Text small warning>Rendering</Text>;
  }
  if (!render) {
    return <Text muted small>Not rendered yet</Text>;
  }

  return (
    <>
      <Text danger={render.status === 'failed'} small success={render.status === 'succeeded'}>
        {render.status === 'failed' ? 'Failed' : 'Rendered'} {utc(render.finished_at || render.started_at)}
        {render.seconds !== undefined ? ` in ${render.seconds} s` : ''}
      </Text>
      {render.status === 'failed' && render.error && (
        <Text danger monospace xsmall>{lastLine(render.error)}</Text>
      )}
    </>
  );
}

// Notebooks and Quarto documents in reports/<name>/, rendered to HTML on a schedule, after a
// pipeline's run, or on request (mage_ai/apps/reports.py).
function Reports() {
  const [showError] = useError(null, {}, [], { uuid: 'Reports' });
  const { data, mutate } = api.data_reports.list({}, { refreshInterval: 5000 });
  const reports: ReportType[] = data?.data_reports;
  const [selected, setSelected] = useState<string>(null);
  const { data: detailData, mutate: mutateDetail } = api.data_reports.detail(
    selected, {}, { refreshInterval: 5000 }, { pauseFetch: !selected },
  );
  const detail: ReportType = selected ? detailData?.data_report : null;
  const [starting, setStarting] = useState<string>(null);

  const renderNow = (name: string) => {
    setStarting(name);
    api.data_reports.create({ data_report: { name } })
      .then((response: any) => {
        if (response?.error) {
          showError({ response });
        }
        mutate();
        mutateDetail();
      })
      .finally(() => setStarting(null));
  };

  if (!reports) {
    return <Spinner />;
  }

  return (
    <>
      <Text bold xlarge>{headline(reports)}</Text>
      <Text muted small>
        Each report is a notebook, a Python file or a Quarto document in reports/&lt;name&gt;/,
        rendered to HTML.
        It reads datasets with mage_ai.apps.dataset(&apos;&lt;id&gt;&apos;).
      </Text>

      {!reports.length && (
        <Spacing mt={2}>
          <MonoStyle>
            {EXAMPLE.split('\n').map(line => (
              <Text key={line} monospace small>{line}</Text>
            ))}
          </MonoStyle>
        </Spacing>
      )}

      {reports.length > 0 && (
        <Spacing mt={3}>
          <TableStyle aria-label="Reports">
            <thead>
              <tr>
                <th>Report</th>
                <th>Renders</th>
                <th>Read by</th>
                <th>Last render</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {reports.map(report => (
                <tr
                  key={report.name}
                  onClick={() => setSelected(report.name === selected ? null : report.name)}
                  style={{ cursor: 'pointer' }}
                >
                  <td>
                    <Text small>{report.title || report.name}</Text>
                    <Text monospace muted xsmall>{report.name}</Text>
                  </td>
                  {report.error ? (
                    <td colSpan={3}><Text danger small>{report.error}</Text></td>
                  ) : (
                    <>
                      <td><Text small>{when(report)}</Text></td>
                      <td><Text small>{report.role} and up</Text></td>
                      <td><RenderState render={report.latest} rendering={report.rendering} /></td>
                    </>
                  )}
                  <td onClick={e => e.stopPropagation()}>
                    <FlexContainer alignItems="center">
                      {report.latest?.status === 'succeeded' && (
                        <>
                          <Link href={renderUrl(report.name)} openNewWindow small>
                            Open
                          </Link>
                          <Spacing ml={2} />
                        </>
                      )}
                      {!report.error && (
                        <Button
                          compact
                          disabled={report.rendering}
                          loading={starting === report.name}
                          onClick={() => renderNow(report.name)}
                        >
                          Render now
                        </Button>
                      )}
                    </FlexContainer>
                  </td>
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
            {detail.title || detail.name}: {detail.renders?.length
              ? `the last ${plural(detail.renders.length, 'render')}` : 'no renders yet'}
          </Headline>
          <Text muted small>
            The {KIND_NAMES[detail.kind] || 'notebook'} renders {when(detail)}
            {detail.recipients?.length ? `; emailed to ${detail.recipients.join(', ')}` : ''}.
          </Text>
          {(detail.renders || []).length > 0 && (
            <TableStyle aria-label="Renders">
              <thead>
                <tr>
                  <th>Render</th>
                  <th>Why</th>
                  <th>State</th>
                  <th>Email</th>
                </tr>
              </thead>
              <tbody>
                {(detail.renders || []).map(render => (
                  <tr key={render.id}>
                    <td>
                      {render.status === 'succeeded' ? (
                        <Link href={renderUrl(detail.name, render.id)} monospace openNewWindow small>
                          {render.id}
                        </Link>
                      ) : <Text monospace small>{render.id}</Text>}
                    </td>
                    <td><Text small>{render.trigger}</Text></td>
                    <td>
                      <RenderState render={render} />
                    </td>
                    <td><Text muted small>{render.email || ''}</Text></td>
                  </tr>
                ))}
              </tbody>
            </TableStyle>
          )}
          {(detail.renders || []).filter(r => r.status === 'failed' && r.error).slice(0, 1).map(r => (
            <Spacing key={r.id} mt={2}>
              <Text bold small>Error of render {r.id}</Text>
              <MonoStyle>
                {r.error.split('\n').map((line, index) => (
                  <Text key={`${index}`} monospace small>{line || ' '}</Text>
                ))}
              </MonoStyle>
            </Spacing>
          ))}
        </Spacing>
      )}
    </>
  );
}

export default Reports;
