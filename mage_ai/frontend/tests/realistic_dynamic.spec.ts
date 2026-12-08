import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Q2: a fan-out pipeline as people write them. A dynamic loader yields one item per
 * region, a child block computes each region's figures, and a block after it gets them
 * reduced into one table. Run once as a trigger would, then read on the run's page.
 */

const SUFFIX = Date.now().toString(36);
const REGIONS = ['north', 'south', 'east'];

const LOAD = `@data_loader
def regions(*args, **kwargs):
    rows = [
        dict(region='north', orders=10),
        dict(region='south', orders=20),
        dict(region='east', orders=30),
    ]
    return [rows, [dict(block_uuid=f"region_{row['region']}") for row in rows]]
`;

const PER_REGION = `@transformer
def per_region(row, *args, **kwargs):
    return dict(region=row['region'], orders=row['orders'], doubled=row['orders'] * 2)
`;

const COMBINE = `import pandas as pd


@transformer
def combine(regions, *args, **kwargs):
    frame = pd.DataFrame(regions).sort_values('region').reset_index(drop=True)
    print(f'combined {len(frame)} regions, {int(frame["doubled"].sum())} doubled orders')
    return frame
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_fanout_${SUFFIX}`);
  await api.addBlock(pipelineUUID, { content: LOAD, name: `regions_${SUFFIX}`, type: 'data_loader' });
  await api.addBlock(pipelineUUID, {
    content: PER_REGION, name: `per_region_${SUFFIX}`, type: 'transformer',
    upstream_blocks: [`regions_${SUFFIX}`],
  });
  await api.addBlock(pipelineUUID, {
    content: COMBINE, name: `combine_${SUFFIX}`, type: 'transformer',
    upstream_blocks: [`per_region_${SUFFIX}`],
  });
  await api.call('PUT', `pipelines/${pipelineUUID}/blocks/regions_${SUFFIX}`, {
    block: { configuration: { dynamic: true } },
  });
  await api.call('PUT', `pipelines/${pipelineUUID}/blocks/per_region_${SUFFIX}`, {
    block: { configuration: { reduce_output: true } },
  });
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(pipelineUUID);
  await apiContext.dispose();
});

test('a dynamic fan-out runs as a trigger would and its run page shows each block', async ({
  page,
}) => {
  test.setTimeout(300_000);
  const run = await api.runOnce(pipelineUUID, `fanout_${SUFFIX}`);
  expect(run.status).toBe('completed');

  // One block run per region for the child, and the reduced block once.
  const { block_runs: blockRuns } = await api.call(
    'GET', `pipeline_runs/${run.id}/block_runs?_limit=50`,
  );
  const names = blockRuns.map(b => b.block_uuid);
  for (const region of REGIONS) {
    expect(names.some(n => n.startsWith(`per_region_${SUFFIX}`) && n.includes(region)
      || n === `per_region_${SUFFIX}:${REGIONS.indexOf(region)}`)).toBe(true);
  }
  expect(blockRuns.every(b => b.status === 'completed')).toBe(true);

  await page.setViewportSize({ height: 1000, width: 1500 });
  await page.goto(`/pipelines/${pipelineUUID}/runs/${run.id}`);
  await expect(page.getByText(`combine_${SUFFIX}`).first()).toBeVisible({ timeout: 60_000 });
  await expect(page.getByText(/failed/i)).toHaveCount(0);

  // The combined block's log line, from the run's logs.
  // The list shows the rows in view; the last block's lines are at its end.
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${run.id}`);
  await expect(page.getByText(/logs? found/).first()).toBeVisible({ timeout: 60_000 });
  await page.getByRole('button', { name: 'Scroll to bottom' }).click();
  await expect(page.getByText(/combined 3 regions, 120 doubled orders/).first())
    .toBeVisible({ timeout: 60_000 });
});
