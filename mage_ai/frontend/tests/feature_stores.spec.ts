import { expect, test } from './base';

// The registry and Feast's answers are stubbed; integration_tests/feast covers the API.
const FEATURE_STORE = {
  configured: true,
  registry: {
    entities: [{ join_keys: ['driver_id'], name: 'driver' }],
    feast_version: '0.66.0',
    feature_services: [{ name: 'driver_model' }],
    feature_views: [{
      entity_columns: [{ name: 'driver_id' }],
      features: [{ dtype: 'Int64', name: 'trips' }],
      name: 'driver_stats',
      online: true,
      ttl_seconds: 86400,
    }],
    on_demand_feature_views: [],
    project: 'drivers',
  },
  repo: 'feature_repo',
  services: [{ compared: null, name: 'driver_model' }],
  worker: 'feast',
};

test('a training set says how many rows Feast\'s own join leaves out', async ({ page }) => {
  let asked = null;
  await page.route('**/api/feature_stores/**', async (route) => {
    if (route.request().method() === 'PUT') {
      asked = route.request().postDataJSON().feature_store;
      await route.fulfill({ json: { feature_store: { ...FEATURE_STORE, result: {
        action: 'training_set', leaked: {}, no_written_time: [], out: 'data/training.parquet',
        rows: 3, rows_left_out_by_feast: 1,
      } } } });
      return;
    }
    await route.fulfill({ json: { feature_store: FEATURE_STORE } });
  });

  await page.goto('/feature-stores');
  await expect(page.getByText('Training set', { exact: true })).toBeVisible();
  await page.locator('select').nth(1).selectOption('driver_model');
  await page.getByPlaceholder('data/entities.parquet').fill('data/entities.parquet');
  await page.getByPlaceholder('data/training.parquet').fill('data/training.parquet');
  await page.getByRole('button', { exact: true, name: 'Build' }).click();

  await expect(page.getByText('Wrote 3 rows to data/training.parquet.')).toBeVisible();
  await expect(page.getByText(
    'Feast\'s own join leaves out 1 of these rows (no value within the TTL)',
    { exact: false },
  )).toBeVisible();
  expect(asked).toMatchObject({
    action: 'training_set', entities: 'data/entities.parquet', service: 'driver_model',
  });
});

test('on-demand views are listed with what they are computed from', async ({ page }) => {
  await page.route('**/api/feature_stores/**', route => route.fulfill({ json: {
    feature_store: {
      ...FEATURE_STORE,
      registry: {
        ...FEATURE_STORE.registry,
        on_demand_feature_views: [{
          features: [{ dtype: 'Float64', name: 'trips_per_day' }],
          name: 'driver_rates',
          sources: ['driver_stats', 'request_time'],
        }],
      },
    },
  } }));

  await page.goto('/feature-stores');
  await expect(page.getByText('1 feature service, 2 views', { exact: false })).toBeVisible();
  await expect(page.getByText('On-demand views', { exact: true })).toBeVisible();
  await expect(page.getByText('driver_rates', { exact: true })).toBeVisible();
  await expect(page.getByText('driver_stats, request_time')).toBeVisible();
  await expect(page.getByText('trips_per_day Float64')).toBeVisible();
});
