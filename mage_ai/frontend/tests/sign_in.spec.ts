import { expect, test } from '@playwright/test';

// The shared fixture in ./base signs in before every test, so this file uses the plain test.
test('reject a wrong password on the sign-in page', async ({ page }) => {
  await page.goto('/sign-in');
  await page.getByRole('textbox').first().fill('admin@admin.com');
  await page.locator('input[type="password"]').fill('not-the-admin-password');
  await page.locator('input[type="password"]').press('Enter');

  await expect(page.getByText('Email/username and/or password invalid.')).toBeVisible();
  await expect(page).toHaveURL(/\/sign-in/);
});

async function signIn(page) {
  await page.getByRole('textbox').first().fill('admin@admin.com');
  await page.locator('input[type="password"]').fill('admin');
  await page.locator('input[type="password"]').press('Enter');
}

// redirect_url sent a user who had just signed in to any site (I-908).
test('after sign-in, redirect_url only leads to a page on this server', async ({ page }) => {
  for (const target of ['https://example.com/', '//example.com/', '/\\example.com/']) {
    await page.context().clearCookies();
    await page.goto(`/sign-in?redirect_url=${encodeURIComponent(target)}`);
    await signIn(page);
    await page.waitForURL((url) => !url.pathname.endsWith('/sign-in'));
    expect(new URL(page.url()).host).toBe(new URL(test.info().project.use.baseURL).host);
  }

  await page.context().clearCookies();
  await page.goto(`/sign-in?redirect_url=${encodeURIComponent('/pipelines')}`);
  await signIn(page);
  await expect(page).toHaveURL(/\/pipelines/);
});
