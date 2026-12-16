import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './e2e',
  workers: 1,
  timeout: 125_000,
  expect: { timeout: 45_000 },
  use: {
    baseURL: 'http://127.0.0.1:4200',
    channel: process.env['ETL_STUDIO_BROWSER'] || 'msedge',
    viewport: { width: 1440, height: 900 },
    trace: 'retain-on-failure',
  },
});
