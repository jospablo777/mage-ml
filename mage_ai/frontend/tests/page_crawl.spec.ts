import { Page } from '@playwright/test';
import { MageApi, OUTPUT_LOADER } from './api';
import { expect, test } from './base';

/*
 * Every page of the app, opened cold at three widths, with a pipeline that has blocks and a
 * finished run: no uncaught error, no console error, no API answer of 500 or more, and at
 * desktop widths no page wider than the window. Each page's screenshot is saved under
 * test-results/crawl/ for a person to look at. The problems of all pages are listed at once.
 */

const STATIC_ROUTES = [
  '/overview', '/pipelines', '/triggers', '/pipeline-runs', '/pipeline-dependencies',
  '/datasets', '/feature-stores', '/files', '/global-data-products', '/global-hooks',
  '/incidents', '/ingestion', '/monitors', '/services', '/compute', '/secrets', '/templates',
  '/terminal', '/version-control', '/workers', '/block-layout',
  '/manage', '/manage/files', '/manage/overview', '/manage/pipeline-runs', '/manage/settings',
  '/manage/users', '/manage/users/new',
  '/settings', '/settings/account/profile', '/settings/platform/preferences',
  '/settings/platform/settings', '/settings/workspace/audit-log',
  '/settings/workspace/import-export', '/settings/workspace/permissions',
  '/settings/workspace/preferences', '/settings/workspace/roles',
  '/settings/workspace/server-health', '/settings/workspace/sync-data',
  '/settings/workspace/users', '/platform/global-hooks',
];

const PIPELINE_ROUTES = [
  '', '/edit', '/triggers', '/runs', '/logs', '/monitors', '/monitors/block-runs',
  '/monitors/block-runtime', '/partitions', '/previews', '/settings', '/syncs', '/backfills',
  '/dashboard', '/docs',
];

const WIDTHS = [
  { height: 900, name: 'desktop', width: 1440 },
  { height: 768, name: 'laptop', width: 1024 },
  { height: 844, name: 'phone', width: 390 },
];

// Console lines that say nothing about the app: the browser's own notices.
const IGNORED_CONSOLE = [
  /Download the React DevTools/,
  /favicon\.ico/,
];

type Problem = { route: string; kind: string; detail: string };

async function visit(page: Page, route: string, width: string, problems: Problem[]) {
  const seen: Problem[] = [];
  const onConsole = (message) => {
    if (message.type() !== 'error') return;
    const text = message.text();
    if (IGNORED_CONSOLE.some(pattern => pattern.test(text))) return;
    seen.push({ detail: text.slice(0, 300), kind: 'console error', route });
  };
  const onPageError = (error: Error) => {
    seen.push({ detail: `${error.message}`.slice(0, 300), kind: 'uncaught error', route });
  };
  const onResponse = (response) => {
    const url = response.url();
    if (response.status() >= 500) {
      seen.push({ detail: `${response.status()} ${url}`, kind: 'server error', route });
    }
  };
  page.on('console', onConsole);
  page.on('pageerror', onPageError);
  page.on('response', onResponse);
  try {
    await page.goto(route, { waitUntil: 'domcontentloaded' });
    await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {
      // Pages that poll never go idle; what they show after 15 s is what is checked.
    });
    const overflow = await page.evaluate(() => (
      document.documentElement.scrollWidth - window.innerWidth));
    // A chart drawn from values it cannot place: paths and dots at NaN.
    const unplaced = await page.evaluate(() => [
      ...document.querySelectorAll('svg path, svg circle, svg rect, svg line'),
    ].filter(element => ['d', 'cx', 'cy', 'x', 'y', 'width', 'height', 'x1', 'x2', 'y1', 'y2']
      .some(name => (element.getAttribute(name) || '').includes('NaN'))).length);
    if (unplaced > 0) {
      seen.push({ detail: `${unplaced} SVG shapes at NaN`, kind: 'chart', route });
    }
    if (overflow > 1 && width !== 'phone') {
      seen.push({ detail: `${overflow}px wider than the window`, kind: 'overflow', route });
    }
    const file = route.replace(/^\//, '').replace(/[^a-zA-Z0-9-]+/g, '_') || 'root';
    await page.screenshot({ fullPage: false, path: `test-results/crawl/${width}/${file}.png` });
  } catch (error) {
    seen.push({ detail: `${error}`.slice(0, 300), kind: 'did not load', route });
  } finally {
    page.off('console', onConsole);
    page.off('pageerror', onPageError);
    page.off('response', onResponse);
  }
  problems.push(...seen);
}


let pipelineUUID: string;
let runId: number;

test.beforeAll(async ({ request }) => {
  const api = await MageApi.signIn(request);
  pipelineUUID = await api.createPipeline(`crawl_${Date.now()}`);
  await api.addBlock(pipelineUUID, { content: OUTPUT_LOADER, name: 'load', type: 'data_loader' });
  runId = (await api.runOnce(pipelineUUID, 'crawl_once')).id;
});

for (const { height, name, width } of WIDTHS) {
  test.use({ failOnClientError: false });

  test(`every page opens cleanly at ${name} width`, async ({ page }) => {
    test.setTimeout(30 * 60 * 1000);
    await page.setViewportSize({ height, width });
    const problems: Problem[] = [];
    const routes = [
      ...STATIC_ROUTES,
      ...PIPELINE_ROUTES.map(suffix => `/pipelines/${pipelineUUID}${suffix}`),
      `/pipelines/${pipelineUUID}/runs/${runId}`,
    ];
    for (const route of routes) {
      await visit(page, route, name, problems);
    }
    expect(problems, JSON.stringify(problems, null, 1)).toEqual([]);
  });
}
