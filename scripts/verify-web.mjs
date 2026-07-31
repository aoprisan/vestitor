// Pre-deploy checks for web/. Run by .github/workflows/pages.yml, and locally
// with `just web-check`. Node only, no dependencies — there is no build step for
// the PWA and adding one just to lint it would not pay for itself.
//
//   node scripts/verify-web.mjs

import { existsSync, readFileSync, readdirSync, writeFileSync, mkdtempSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join, basename } from 'node:path';

const WEB = 'web';
const failures = [];

const ok = (msg) => console.log(`ok    ${msg}`);
const fail = (msg) => {
  failures.push(msg);
  console.error(`FAIL  ${msg}`);
};

// --- JSON parses ---------------------------------------------------------

for (const file of ['manifest.webmanifest']) {
  const path = join(WEB, file);
  try {
    JSON.parse(readFileSync(path, 'utf8'));
    ok(`${path} parses`);
  } catch (err) {
    fail(`${path}: ${err.message}`);
  }
}

// --- scripts parse as modules -------------------------------------------

// `node --check` parses .js as CommonJS, which rejects `import`. Copying to .mjs
// gets a module-mode parse without pulling in a bundler.
const scratch = mkdtempSync(join(tmpdir(), 'vestitor-web-'));
for (const name of readdirSync(WEB).filter((f) => f.endsWith('.js'))) {
  const copy = join(scratch, `${basename(name, '.js')}.mjs`);
  writeFileSync(copy, readFileSync(join(WEB, name)));
  try {
    execFileSync(process.execPath, ['--check', copy], { stdio: 'pipe' });
    ok(`${join(WEB, name)} parses`);
  } catch (err) {
    fail(`${join(WEB, name)}: ${err.stderr?.toString().trim() || err.message}`);
  }
}

// --- the service worker precache list resolves ---------------------------

const sw = readFileSync(join(WEB, 'sw.js'), 'utf8');
const shell = sw.match(/const SHELL = \[([\s\S]*?)\];/);
if (!shell) {
  fail('web/sw.js: could not find the SHELL array');
} else {
  const paths = [...shell[1].matchAll(/'([^']+)'/g)].map((m) => m[1]);
  if (!paths.length) fail('web/sw.js: SHELL array is empty');
  const missing = paths
    .map((p) => p.replace(/^\.\//, ''))
    .filter((p) => p !== '' && !existsSync(join(WEB, p)));
  if (missing.length) fail(`web/sw.js precaches missing files: ${missing.join(', ')}`);
  else ok(`web/sw.js precache list resolves (${paths.length} entries)`);
}

// --- manifest icons exist ------------------------------------------------

try {
  const manifest = JSON.parse(readFileSync(join(WEB, 'manifest.webmanifest'), 'utf8'));
  const missing = manifest.icons
    .map((i) => i.src.replace(/^\.\//, ''))
    .filter((src) => !existsSync(join(WEB, src)));
  if (missing.length) fail(`manifest icons missing: ${missing.join(', ')}`);
  else ok(`manifest declares ${manifest.icons.length} icons, all present`);
} catch {
  /* already reported by the JSON check */
}

// --- nothing absolute -----------------------------------------------------

// The site is served from /<repo>/ on GitHub Pages, so a root-absolute asset
// path would 404 there while working fine on localhost. Catch it here instead.
const absolute = [];
for (const name of readdirSync(WEB).filter((f) => /\.(html|css|js|webmanifest)$/.test(f))) {
  const text = readFileSync(join(WEB, name), 'utf8');
  for (const attr of text.matchAll(/(?:src|href)="(\/[^/][^"]*)"/g)) {
    absolute.push(`${name}: ${attr[1]}`);
  }
}
if (absolute.length) fail(`root-absolute asset paths break under /<repo>/: ${absolute.join(', ')}`);
else ok('all asset paths are relative');

// --- the console is wired to the real service ----------------------------

const app = readFileSync(join(WEB, 'app.js'), 'utf8');
const liveService = readFileSync(join(WEB, 'live-service.js'), 'utf8');
const notifications = readFileSync(join(WEB, 'notifications.js'), 'utf8');
if (app.includes('MockService') || app.includes('./mock.js')) {
  fail('web/app.js still imports the synthetic mock service');
} else {
  ok('web/app.js uses the live service client');
}
for (const capability of ['requestAlertPermission', 'showAlertNotification']) {
  if (!app.includes(capability)) fail(`web/app.js does not use ${capability}`);
  else ok(`web/app.js uses ${capability}`);
}
const serviceWorker = readFileSync(join(WEB, 'sw.js'), 'utf8');
if (!serviceWorker.includes("addEventListener('notificationclick'")) {
  fail('web/sw.js does not handle notification clicks');
} else {
  ok('web/sw.js opens alert destinations from notification clicks');
}

try {
  let shown;
  class TestNotification {
    static permission = 'granted';
    static async requestPermission() {
      return 'granted';
    }
  }
  const env = {
    Notification: TestNotification,
    navigator: {
      serviceWorker: {
        ready: Promise.resolve({
          showNotification: async (title, options) => {
            shown = { title, options };
          },
        }),
      },
    },
  };
  const encodedNotifications = Buffer.from(notifications).toString('base64');
  const notificationApi = await import(`data:text/javascript;base64,${encodedNotifications}`);
  const permission = await notificationApi.requestAlertPermission(env);
  const delivered = await notificationApi.showAlertNotification({
    id: 'alert-1',
    title: 'Hormuz shipping lane closes',
    source: 'wire',
    canonical_url: 'https://example.com/story',
    tickers: [],
    topics: ['hormuz'],
  }, env);
  await notificationApi.showAlertNotification({
    id: 'ignition-1',
    title: 'Third Nvidia development in ten minutes',
    source: 'wire-b',
    canonical_url: 'https://example.com/ignition',
    tickers: ['NVDA'],
    topics: ['semis'],
    ignition: [{ ticker: 'NVDA', state: 'surging', intensity: 0.73 }],
  }, env);
  const ignitionBody = shown?.options?.body;
  await notificationApi.showAlertNotification({
    id: 'collision-1',
    title: 'Nvidia cuts guidance after earlier raise report',
    source: 'wire-b',
    canonical_url: 'https://example.com/collision',
    tickers: ['NVDA'],
    topics: ['semis'],
    claim_collisions: [{
      ticker: 'NVDA',
      axis: 'guidance',
      confidence: 0.81,
      kind: 'cross_source',
    }],
  }, env);
  if (
    permission !== 'granted'
    || !delivered
    || !ignitionBody?.startsWith('IGNITION NVDA 73%')
    || shown?.title !== 'Nvidia cuts guidance after earlier raise report'
    || shown?.options?.data?.url !== 'https://example.com/collision'
    || !shown?.options?.body?.startsWith('COLLISION NVDA guidance 81%')
  ) {
    fail('native notification delivery did not preserve ignition/collision context and destination');
  } else {
    ok('native notification delivery preserves ignition/collision context and alert destination');
  }
} catch (err) {
  fail(`native notification behavior check failed: ${err.message}`);
}

for (const endpoint of ['./config', './recent', './health', './stream']) {
  if (!liveService.includes(endpoint)) fail(`web/live-service.js does not use ${endpoint}`);
  else ok(`web/live-service.js uses ${endpoint}`);
}

// Exercise hydration plus one SSE insert without adding a browser dependency.
const originalFetch = globalThis.fetch;
const OriginalEventSource = globalThis.EventSource;
const originalSetInterval = globalThis.setInterval;
try {
  let recentRequests = 0;
  let resolveRecentRefresh;
  const recentRefresh = new Promise((resolve) => {
    resolveRecentRefresh = resolve;
  });
  const responses = {
    './config': {
      threshold: 0.62,
      weights: {},
      recent_capacity: 1000,
      sources: [{ id: 'real-source', kind: 'rss', tier: 1, poll_interval_secs: 30 }],
    },
    './recent?n=200': {
      count: 1,
      events: [{
        id: 'shared',
        title: 'Initial snapshot',
        ts_ingested: '2026-07-30T07:59:00Z',
      }],
    },
    './health': {
      status: 'ok',
      adapters_configured: 1,
      adapters_unhealthy: [],
      latency: {},
      events: {},
      adapters: [],
    },
  };
  globalThis.fetch = async (path) => {
    if (path === './recent?n=200' && ++recentRequests > 1) {
      return recentRefresh;
    }
    return {
      ok: true,
      status: 200,
      json: async () => structuredClone(responses[path]),
    };
  };
  globalThis.setInterval = () => 1;
  class TestEventSource {
    static latest;
    listeners = new Map();
    closed = false;
    constructor(url) {
      this.url = url;
      TestEventSource.latest = this;
    }
    addEventListener(name, listener) {
      this.listeners.set(name, listener);
    }
    emit(name, data = '') {
      this.listeners.get(name)?.({ data });
    }
    close() {
      this.closed = true;
    }
  }
  globalThis.EventSource = TestEventSource;

  const encoded = Buffer.from(liveService).toString('base64');
  const { LiveService } = await import(`data:text/javascript;base64,${encoded}`);
  const service = await LiveService.load();
  let delivered = null;
  service.subscribe((kind, event) => {
    delivered = { kind, event };
  });
  service.start();
  TestEventSource.latest.emit('open');
  TestEventSource.latest.emit(
    'update',
    JSON.stringify({
      kind: 'update',
      id: 'shared',
      title: 'Newer live update',
      ts_ingested: '2026-07-30T07:59:00Z',
    }),
  );
  resolveRecentRefresh({
    ok: true,
    status: 200,
    json: async () => ({
      count: 1,
      events: [{
        id: 'shared',
        title: 'Older in-flight snapshot',
        ts_ingested: '2026-07-30T07:59:00Z',
      }],
    }),
  });
  await new Promise(setImmediate);
  TestEventSource.latest.emit(
    'event',
    JSON.stringify({
      kind: 'event',
      id: 'live-1',
      title: 'A real fetched story',
      ts_ingested: '2026-07-30T08:00:00Z',
    }),
  );
  if (TestEventSource.latest.url !== './stream') fail('LiveService did not open ./stream');
  else if (service.connection !== 'live') fail('LiveService did not enter the live state');
  else if (service.events.find((event) => event.id === 'shared')?.title !== 'Newer live update') {
    fail('LiveService let an older /recent refresh overwrite a newer SSE update');
  }
  else if (service.events[0]?.id !== 'live-1' || delivered?.kind !== 'event') {
    fail('LiveService did not merge and publish an SSE event');
  } else {
    ok('LiveService hydrates API state, preserves newer SSE updates and publishes events');
  }
  service.pause();
  if (!TestEventSource.latest.closed || service.connection !== 'paused') {
    fail('LiveService did not close and pause the SSE connection');
  } else {
    ok('LiveService pauses the SSE connection');
  }
} catch (err) {
  fail(`LiveService behavior check failed: ${err.message}`);
} finally {
  globalThis.fetch = originalFetch;
  globalThis.EventSource = OriginalEventSource;
  globalThis.setInterval = originalSetInterval;
}

if (failures.length) {
  console.error(`\n${failures.length} check(s) failed`);
  process.exit(1);
}
console.log('\nall checks passed');
