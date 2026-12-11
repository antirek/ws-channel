import {test, expect, Page} from '@playwright/test';

async function waitReady(page: Page): Promise<void> {
  await expect(page.locator('#readyPill')).toHaveText('READY');
}

async function sessionId(page: Page): Promise<string> {
  const text = await page.locator('#sessionId').textContent();
  return (text || '').trim();
}

test.describe('demo SharedWorker multi-tab smoke', () => {
  test('two pages → one server WS, same session, sharedMode=worker', async ({
    browser,
    request,
  }) => {
    const metrics = async () => {
      const res = await request.get('/metrics');
      expect(res.ok()).toBeTruthy();
      return res.json() as Promise<{connections_current: number}>;
    };

    const before = await metrics();

    const context = await browser.newContext();
    const page1 = await context.newPage();
    const page2 = await context.newPage();

    await page1.goto('/');
    await page2.goto('/');

    // default transport is shared (SharedWorker)
    await expect(page1.locator('#transport')).toHaveValue('shared');
    await expect(page2.locator('#transport')).toHaveValue('shared');

    await waitReady(page1);
    await waitReady(page2);

    await expect(page1.locator('#sharedMode')).toHaveText('worker');
    await expect(page2.locator('#sharedMode')).toHaveText('worker');

    await expect(page1.locator('#sessionId')).not.toHaveText('—');
    await expect(page2.locator('#sessionId')).not.toHaveText('—');
    const s1 = await sessionId(page1);
    const s2 = await sessionId(page2);
    expect(s1).toBe(s2);

    // Two tabs must add exactly one server connection (not +2)
    await expect
      .poll(async () => (await metrics()).connections_current)
      .toBe(before.connections_current + 1);

    // Echo from page2 only — UI stays ready (smoke that request path works)
    await page2.locator('#btnEcho').click();
    await expect(page2.locator('#log')).toContainText('← echo');
    await expect(page1.locator('#readyPill')).toHaveText('READY');
    await expect(page2.locator('#readyPill')).toHaveText('READY');

    await context.close();
  });
});
