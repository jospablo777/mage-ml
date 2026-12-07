import { Page } from '@playwright/test';

import { expect, test } from './base';

/*
 * The editor's terminal is a terminal emulator (xterm.js, T1): what programs print is
 * applied as a terminal applies it. The line editor it replaced printed every redraw of
 * Python 3.13's REPL as a new copy of the line (">>> i>>> im>>> imp"), and the pty stayed
 * 24x80. MAGE_E2E_PYTHONS lists more interpreters to try the REPL with (3.13, 3.14).
 */

// The terminal is one shell shared by every session, so the tests run one at a time and
// each step prints a token no other step prints. Every check matches output the shell
// computed, never the typed command, which the terminal also shows.
const run = Date.now().toString(36);
let steps = 0;
const token = () => `${run}x${(steps += 1)}`;

test.describe.configure({ mode: 'serial' });

async function openTerminal(page: Page) {
  await page.setViewportSize({ height: 900, width: 1400 });
  await page.goto('/terminal');
  const rows = page.locator('.xterm-rows');
  await expect(rows).toBeVisible({ timeout: 60_000 });
  await page.locator('.xterm').first().click();
  return rows;
}

async function type(page: Page, text: string) {
  await page.keyboard.type(text);
  await page.keyboard.press('Enter');
}

test('a shell command prints in the terminal', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `echo shell-$((6*7))-${t}`);
  await expect(rows).toContainText(`shell-42-${t}`);
});

const pythons = ['python3', ...(process.env.MAGE_E2E_PYTHONS || '').split(',').filter(Boolean)];

for (const python of pythons) {
  test(`the Python REPL redraws its line in place (${python})`, async ({ page }) => {
    const rows = await openTerminal(page);
    const t = token();
    await type(page, `${python} -q`);
    await type(page, `'started-%d-${t}' % (5 * 5)`);
    await expect(rows).toContainText(`'started-25-${t}'`, { timeout: 30_000 });
    const name = `repl_${t}`;
    await type(page, `${name} = 'repl-%d-${t}' % (6 * 7)`);
    await type(page, name);
    await expect(rows).toContainText(`'repl-42-${t}'`);
    // Each keystroke redrew the line; the old terminal kept every copy.
    await expect(rows).not.toContainText(`>>> ${name.slice(0, 3)}>>>`);
    await type(page, 'exit()');
    await type(page, `echo back-$((2*4))-${t}`);
    await expect(rows).toContainText(`back-8-${t}`, { timeout: 15_000 });
  });
}

// Every line the shell printed, from the emulator's buffer, scrollback included.
async function bufferLines(page: Page): Promise<string[]> {
  return page.getByTestId('terminal').first().evaluate((element) => {
    // @ts-ignore
    const buffer = element.xterm.buffer.active;
    const lines = [];
    for (let i = 0; i < buffer.length; i += 1) {
      lines.push(buffer.getLine(i).translateToString(true));
    }
    return lines;
  });
}

test('a long output arrives whole and in order', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  // 3,000 lines in many websocket messages; none may be lost or reordered.
  const lines = `'\\n'.join('L%04d-${t}' % i for i in range(3000))`;
  await type(page, `python3 -c "print(${lines}); print('done-%d-${t}' % 3000)"`);
  await expect(rows).toContainText(`done-3000-${t}`, { timeout: 30_000 });
  const printed = (await bufferLines(page)).filter(line => line.endsWith(`-${t}`)
    && line.startsWith('L'));
  expect(printed.length).toBe(3000);
  expect(printed[0]).toBe(`L0000-${t}`);
  expect(printed[2999]).toBe(`L2999-${t}`);
  expect(printed.every((line, i) => line === `L${String(i).padStart(4, '0')}-${t}`)).toBe(true);
});

test('the shell knows the pane is wider than 80 columns', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `echo size-$((1+1))-${t} $(stty size)`);
  // xterm draws spaces as no-break spaces; \s matches both.
  const printed = new RegExp(`size-2-${t}\\s+(\\d+)\\s+(\\d+)`);
  const line = rows.getByText(printed);
  await expect(line).toBeVisible();
  const [, height, width] = (await line.textContent()).match(printed) || [];
  expect(Number(width)).toBeGreaterThan(80);
  expect(Number(height)).toBeGreaterThan(10);
});

test('a progress line redraws in place', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `python3 -c "import sys, time
for i in range(4): sys.stdout.write('\\\\rbar-${t} ' + str(i * 7)); sys.stdout.flush(); time.sleep(0.1)
print()"`);
  await expect(rows).toContainText(`bar-${t} 21`);
  await expect(rows).not.toContainText(`bar-${t} 0bar-${t}`);
});

test('Ctrl-C stops a running command', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `sleep 60; echo slept-${t}`);
  await page.waitForTimeout(500);
  await page.keyboard.press('Control+C');
  await type(page, `echo after-$((2+3))-${t}`);
  // Without Ctrl-C the shell would still be asleep for a minute.
  await expect(rows).toContainText(`after-5-${t}`, { timeout: 10_000 });
});

// The terminal's own keys (keys.ts): Ctrl+Shift+F to find, Ctrl with = and 0 to zoom;
// Cmd works too, on every system.
const findKey = 'Control+Shift+F';
const zoomIn = 'Control+Equal';
const zoomReset = 'Control+Digit0';

test('find highlights the matches in the output and Escape returns to the shell', async ({
  page,
}) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `for i in 1 2 3; do echo hit-$((1+1))-${t}; done`);
  await expect(rows).toContainText(`hit-2-${t}`);
  await page.keyboard.press(findKey);
  const search = page.getByTestId('terminal-search');
  await expect(search).toBeVisible();
  await page.keyboard.type(`hit-2-${t}`);
  // Three printed lines; the typed command has $((1+1)), not 2.
  await expect(search).toContainText('of 3');
  await page.keyboard.press('Enter');
  await expect(search).toContainText(/\d of 3/);
  await page.keyboard.press('Escape');
  await expect(search).toBeHidden();
  // Keys go to the shell again.
  await type(page, `echo found-$((4+4))-${t}`);
  await expect(rows).toContainText(`found-8-${t}`);
});

test('zoom changes the font size and the shell gets the new size', async ({ page }) => {
  const rows = await openTerminal(page);
  const size = async (label: string) => {
    const t = token();
    await type(page, `echo ${label}-$((1+1))-${t} $(stty size)`);
    const printed = new RegExp(`${label}-2-${t}\\s+(\\d+)\\s+(\\d+)`);
    const line = rows.getByText(printed);
    await expect(line).toBeVisible();
    const [, height, width] = (await line.textContent()).match(printed);
    return { height: Number(height), width: Number(width) };
  };
  const before = await size('before');
  await page.keyboard.press(zoomIn);
  await page.keyboard.press(zoomIn);
  await expect(page.getByTestId('terminal-zoom')).toContainText('15 px');
  const after = await size('after');
  expect(after.width).toBeLessThan(before.width);
  await page.keyboard.press(zoomReset);
  await expect(page.getByTestId('terminal-zoom')).toContainText('13 px');
});

test('a project file in the output opens in the file editor', async ({ page }) => {
  const rows = await openTerminal(page);
  const t = token();
  // As a traceback prints it: the absolute path under the project, with the line.
  await type(page, `echo "  File \\"$PWD/io_config.yaml\\", line $((1+1)), in probe_${t}"`);
  const printed = rows.getByText(new RegExp(`line 2, in probe_${t}`));
  await expect(printed).toBeVisible();
  const box = await printed.boundingBox();
  const cols = await page.getByTestId('terminal').first()
    // @ts-ignore
    .evaluate(element => element.xterm.cols);
  const width = (await rows.boundingBox()).width / cols;
  const popup = page.waitForEvent('popup');
  // The path starts after `  File "`, 8 columns in.
  await page.mouse.move(box.x + width * 12, box.y + box.height / 2);
  await page.mouse.click(box.x + width * 12, box.y + box.height / 2);
  const editor = await popup;
  await editor.waitForLoadState();
  expect(editor.url()).toContain('/files?file_path=io_config.yaml');
  await editor.close();
});

test('a tab can be renamed, and keeps its name and its shell after a reload', async ({
  page,
}) => {
  const rows = await openTerminal(page);
  const t = token();
  await type(page, `export KEPT_${t}=$((5*5))`);
  await page.getByText('Main MageML').first().click({ button: 'right' });
  await page.getByText('Rename tab').click();
  const field = page.getByLabel('Tab name');
  await expect(field).toBeFocused();
  await field.fill(`builds ${t}`);
  await field.press('Enter');
  await expect(page.getByText(`builds ${t}`)).toBeVisible();

  await page.reload();
  await expect(page.getByText(`builds ${t}`)).toBeVisible({ timeout: 60_000 });
  await page.locator('.xterm').first().click();
  // The same shell: the variable set before the rename is still there.
  await type(page, `echo kept-$KEPT_${t}-${t}`);
  await expect(rows).toContainText(`kept-25-${t}`);

  // Escape leaves the name as it was.
  await page.getByText(`builds ${t}`).click({ button: 'right' });
  await page.getByText('Rename tab').click();
  await page.getByLabel('Tab name').fill('not kept');
  await page.getByLabel('Tab name').press('Escape');
  await expect(page.getByText(`builds ${t}`)).toBeVisible();
});

test('a shell that ended says so, and Enter starts a new one', async ({ page }) => {
  const rows = await openTerminal(page);
  await type(page, 'exit');
  await expect(rows).toContainText('The shell ended. Press Enter to start a new one.', {
    timeout: 15_000,
  });
  await page.keyboard.press('Enter');
  const t = token();
  await type(page, `echo again-$((3*3))-${t}`);
  await expect(rows).toContainText(`again-9-${t}`, { timeout: 30_000 });
});
