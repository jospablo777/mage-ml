import { defineConfig, devices } from '@playwright/test';

const port = Number(process.env.MAGE_TEST_SERVER_PORT || 6789);
const externalBaseURL = process.env.MAGE_TEST_SERVER_URL;
const baseURL = externalBaseURL || `http://127.0.0.1:${port}`;

export default defineConfig({
  expect: { timeout: 45000 },
  forbidOnly: !!process.env.CI,
  fullyParallel: false,
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
  // A server that stops answering once failed every later test after its full timeout,
  // and the job ran into its 90 minute limit; the whole run gets 40 minutes, and the list
  // reporter shows in the job log which test was running.
  globalTimeout: 40 * 60 * 1000,
  reporter: [['list'], ['html', { open: 'never' }]],
  retries: process.env.CI ? 2 : 0,
  testDir: './tests',
  timeout: 100000,
  workers: 1,
  // A failure keeps the page as it was: the traces held only the API calls when the
  // kernel recovery spec failed in CI (G1).
  use: { baseURL, colorScheme: 'dark', screenshot: 'only-on-failure', trace: 'retain-on-failure' },
  webServer: externalBaseURL ? undefined : {
    command: `python mage_ai/cli/main.py start test_project --host 127.0.0.1 --port ${port}`,
    cwd: '../../',
    env: { PYTHONPATH: '.', REQUIRE_USER_AUTHENTICATION: '1' },
    reuseExistingServer: false,
    url: baseURL,
    timeout: 120000,
    // SIGTERM, as a deployment stops it: the server stops its kernels, which run in
    // sessions of their own. The default SIGKILL of the process group left them running
    // until the runner ended them as orphans.
    gracefulShutdown: { signal: 'SIGTERM', timeout: 30000 },
  },
});
