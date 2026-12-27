const { chromium } = require('playwright');
const fs = require('fs');
exports.open = async ({ width = 1280, height = 900, scale = 1, from = '/tmp/e2e/profile', keep = false, settings, mobile = false, timezoneId } = {}) => {
  const dir = keep ? from : `/tmp/e2e/run-${process.pid}-${exports.n = (exports.n ?? 0) + 1}`;
  if (!keep) fs.cpSync(from, dir, { recursive: true });
  const ctx = await chromium.launchPersistentContext(dir, { viewport: { width, height }, deviceScaleFactor: scale, serviceWorkers: 'block', isMobile: mobile, timezoneId, hasTouch: mobile, channel:'chrome', headless:false, args: [] });
  await ctx.addInitScript((s) => {
    delete window.SharedWorker;
    if (s) for (const [k, v] of Object.entries(s)) { if (localStorage.getItem(k) === null || k.startsWith('force:')) localStorage.setItem(k.replace('force:', ''), v); }
  }, settings);
  const page = ctx.pages()[0] ?? await ctx.newPage();
  page.on('pageerror', (e) => console.log('pageerror', e.message));
  page.on('console', (m) => { if (m.type() === 'error') console.log('console.error', m.text().slice(0, 300)); });
  return { ctx, page, dir, worker: () => page.workers()[0], done: async () => { await ctx.close(); if (!keep) fs.rmSync(dir, { recursive: true, force: true }); } };
};
exports.rule = (everyMinutes) => JSON.stringify({ enabled: true, rules: [{ id: 'r1', enabled: true, mode: 'clock', everyMinutes, start: '00:00', end: '23:59', days: [0,1,2,3,4,5,6], amount: 'day', numDays: 1 }], pauseAtPhaseBoundaries: true, keepAwake: false, logLimit: 50 });
