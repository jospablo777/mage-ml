import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * A block with an approval step waits in its run; Approve on the run page lets it run. The
 * panel's buttons called api.block_run_approvals.updateAsync, which the API object did not
 * have: a click threw "updateAsync is not a function" and the run waited until its timeout
 * (I-907).
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  await apiContext.dispose();
});

test('Approve on the run page lets the waiting block run', async ({ page }) => {
  test.setTimeout(240000);
  const uuid = await api.createPipeline(`ui_approval_${SUFFIX}`);
  const load = `approval_load_${SUFFIX}`;
  const write = `approval_write_${SUFFIX}`;
  await api.addBlock(uuid, {
    content: '@data_loader\ndef load(*args, **kwargs):\n    return 1\n',
    name: load,
    type: 'data_loader',
  });
  await api.addBlock(uuid, {
    content: '@data_exporter\ndef write(value, *args, **kwargs):\n    print(value)\n',
    name: write,
    type: 'data_exporter',
    upstream_blocks: [load],
  });
  await api.call('PUT', `pipelines/${uuid}/blocks/${write}`, {
    block: { configuration: { approval: { message: 'Write it?', timeout: '1h' } } },
  });
  try {
    const startTime = new Date(Date.now() - 60000).toISOString().replace('T', ' ').slice(0, 19);
    await api.call('POST', `pipelines/${uuid}/pipeline_schedules`, {
      pipeline_schedule: {
        name: `once_${SUFFIX}`,
        schedule_interval: '@once',
        schedule_type: 'time',
        start_time: startTime,
        status: 'active',
      },
    });
    let runId: number;
    await expect.poll(async () => {
      const body = await api.call('GET', `block_run_approvals?pipeline_uuid=${uuid}`);
      runId = body.block_run_approvals?.[0]?.pipeline_run_id;

      return runId;
    }, { intervals: [2000], timeout: 120000 }).toBeTruthy();

    await page.goto(`/pipelines/${uuid}/runs/${runId}`);
    await expect(page.getByText('Waiting for approval')).toBeVisible();
    await expect(page.getByText('Write it?')).toBeVisible();
    await page.getByPlaceholder('Comment, kept with the decision').fill('checked');
    await page.getByRole('button', { name: 'Approve' }).click();
    await expect(page.getByText('Waiting for approval')).toHaveCount(0, { timeout: 30000 });

    await expect.poll(async () => {
      const body = await api.call('GET', `pipeline_runs/${runId}`);

      return body.pipeline_run?.status;
    }, { intervals: [2000], timeout: 120000 }).toBe('completed');
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
