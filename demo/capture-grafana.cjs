const { chromium } = require('/tmp/webhook-browser/node_modules/playwright');
const { mkdir } = require('node:fs/promises');
const { dirname } = require('node:path');

async function capture() {
  const output = process.argv[2];
  await mkdir(dirname(output), { recursive: true });
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage({ viewport: { width: 1512, height: 980 } });
    await page.goto('http://127.0.0.1:3000/login');
    await page.locator('input[name="user"]').fill('admin');
    await page.locator('input[name="password"]').fill(process.env.GRAFANA_ADMIN_PASSWORD);
    await page.getByRole('button', { name: /log in/i }).click();
    await page.waitForURL((url) => url.pathname !== '/login');
    const url = 'http://127.0.0.1:3000/d/webhook-delivery/webhook-delivery-operations?from=now-50s&to=now&timezone=utc&kiosk';
    await page.goto(url);
    for (const title of ['Queued deliveries', 'Awaiting publication', 'Retries waiting', 'Oldest queued delivery', 'Delivery state over time', 'Recorded attempts over time']) {
      await page.getByText(title, { exact: true }).first().waitFor({ timeout: 15000 });
    }
    await page.locator('canvas').nth(1).waitFor({ timeout: 15000 });
    await page.getByText('100', { exact: true }).first().waitFor({ timeout: 12000 }).catch(() => {});
    await page.screenshot({ path: output, animations: 'disabled' });
  } finally {
    await browser.close();
  }
}
capture().catch((error) => { process.exitCode = 1; console.error(error); });
