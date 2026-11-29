import { expect, test } from './base';

test('the pipelines page reads one page of pipelines, not all of them first', async ({ page }) => {
  const lists: URLSearchParams[] = [];
  page.on('request', (request) => {
    const url = new URL(request.url());
    if (url.pathname === '/api/pipelines') {
      lists.push(url.searchParams);
    }
  });

  await page.goto('/pipelines');
  await expect(page.getByText('Name', { exact: true })).toBeVisible();
  await page.waitForLoadState('networkidle');

  expect(lists.length).toBeGreaterThan(0);
  for (const params of lists) {
    expect(params.get('_limit')).toBe('30');
  }
});
