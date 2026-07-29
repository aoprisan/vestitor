#!/usr/bin/env node
/**
 * A stand-in for the Phase 1 service, for working on the client without the
 * real one running — and, more usefully, for exercising the failure paths the
 * real one will not reproduce on demand.
 *
 *   node web/mock-service.mjs --port 8788
 *   node web/dev-proxy.mjs --upstream http://127.0.0.1:8788
 *
 * Flags:
 *   --rate 4000     ms between synthetic events
 *   --drop 0        drop every Nth second of stream connection (0 = never)
 *   --dead nvidia-newsroom,asml-news   adapters reported unhealthy in /health
 *   --silent        accept /stream connections and then send nothing at all,
 *                   keep-alives included: the "looks connected, is dead" case
 *
 * Speaks the same shapes as the real service: named `event`/`update` frames,
 * `:keep-alive` comments every 15s, /recent as {count, events}, /health with
 * the same adapter fields.
 */

import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';

const args = new Map();
for (let i = 2; i < process.argv.length; i += 1) {
  if (!process.argv[i].startsWith('--')) continue;
  const key = process.argv[i].replace(/^--/, '');
  const next = process.argv[i + 1];
  args.set(key, next && !next.startsWith('--') ? next : 'true');
}

const PORT = Number(args.get('port') || 8788);
const RATE_MS = Number(args.get('rate') || 4000);
const DROP_EVERY_S = Number(args.get('drop') || 0);
const SILENT = args.get('silent') === 'true';
const DEAD = new Set((args.get('dead') || '').split(',').filter(Boolean));

const STARTED = new Date();

const SOURCES = [
  { id: 'nvidia-newsroom', tickers: ['NVDA'], topics: ['bigtech', 'semis', 'ai'] },
  { id: 'amd-ir', tickers: ['AMD'], topics: ['semis', 'ai'] },
  { id: 'sec-8k-current', tickers: [], topics: ['filings'] },
  { id: 'asml-news', tickers: ['ASML'], topics: ['semis'] },
  { id: 'truthsocial-realdonaldtrump', tickers: [], topics: [] },
  { id: 'semianalysis', tickers: ['NVDA', 'TSM'], topics: ['semis', 'ai'] },
];

const HEADLINES = [
  'announces next-generation accelerator architecture',
  'files Form 8-K, Item 2.02 Results of Operations',
  'raises full-year revenue guidance above consensus',
  'reports HBM supply agreement through 2027',
  'confirms EUV tool shipment delay to China customers',
  'names new chief financial officer, effective immediately',
  'discloses export licence revocation affecting data-centre GPUs',
  'commentary: advanced packaging capacity is the real constraint',
];

/** @type {any[]} */
const ring = [];
let seq = 0;

function makeEvent() {
  const src = SOURCES[Math.floor(Math.random() * SOURCES.length)];
  const now = new Date();
  // A publication timestamp is sometimes missing and sometimes hours old, both
  // of which the client has to render honestly.
  const roll = Math.random();
  const published = roll < 0.15 ? null
    : new Date(now.getTime() - Math.round(Math.random() ** 3 * 900_000));
  const score = Math.min(1, Math.max(0, Math.random() ** 1.6 + (Math.random() < 0.12 ? 0.45 : 0)));
  const headline = HEADLINES[Math.floor(Math.random() * HEADLINES.length)];
  const nSources = Math.random() < 0.2 ? 2 + Math.floor(Math.random() * 2) : 1;

  seq += 1;
  return {
    id: randomUUID().replace(/-/g, '').slice(0, 32),
    ts_published: published ? published.toISOString() : null,
    ts_ingested: now.toISOString(),
    source: src.id,
    title: `${src.id.split('-')[0].toUpperCase()} ${headline} (#${seq})`,
    canonical_url: `https://example.invalid/${seq}`,
    raw_text: headline,
    topics: src.topics,
    tickers: src.tickers,
    score: Math.round(score * 10000) / 10000,
    alerted: score >= 0.62,
    sources: Array.from({ length: nSources }, (_, i) => ({
      source: i === 0 ? src.id : `wire-${i}`,
      url: `https://example.invalid/${seq}/${i}`,
      ts_published: published ? published.toISOString() : null,
      ts_ingested: now.toISOString(),
    })),
    score_parts: { total: Math.round(score * 10000) / 10000 },
  };
}

const clients = new Set();

setInterval(() => {
  const ev = makeEvent();
  ring.push(ev);
  while (ring.length > 1000) ring.shift();
  broadcast('event', ev);

  // Occasionally re-emit as an update, the way a second wire merging in does.
  if (Math.random() < 0.15) {
    setTimeout(() => {
      const upd = { ...ev, score: Math.min(1, ev.score + 0.2) };
      upd.alerted = upd.score >= 0.62;
      upd.sources = [...ev.sources, { source: 'wire-late', url: ev.canonical_url, ts_published: ev.ts_published, ts_ingested: new Date().toISOString() }];
      const i = ring.findIndex((e) => e.id === ev.id);
      if (i !== -1) ring[i] = upd;
      broadcast('update', upd);
    }, 2500);
  }
}, RATE_MS);

function broadcast(kind, ev) {
  if (SILENT) return;
  const payload = JSON.stringify({ kind, ...ev });
  for (const res of clients) {
    res.write(`id: ${ev.id}\nevent: ${kind}\ndata: ${payload}\n\n`);
  }
}

// Same 15s comment keep-alive as axum's KeepAlive. The client's watchdog is
// calibrated against this interval, so the mock has to honour it exactly.
setInterval(() => {
  if (SILENT) return;
  for (const res of clients) res.write(':keep-alive\n\n');
}, 15_000);

createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');

  if (url.pathname === '/stream') {
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-store',
      connection: 'keep-alive',
    });
    res.flushHeaders?.();
    clients.add(res);
    req.on('close', () => clients.delete(res));

    if (DROP_EVERY_S > 0) {
      setTimeout(() => { clients.delete(res); res.destroy(); }, DROP_EVERY_S * 1000);
    }
    return;
  }

  if (url.pathname === '/recent') {
    const n = Math.max(1, Number(url.searchParams.get('n') || 100));
    const events = ring.slice(-n).reverse();
    json(res, { count: events.length, events });
    return;
  }

  if (url.pathname === '/health') {
    const adapters = SOURCES.map((s) => {
      const dead = DEAD.has(s.id);
      return {
        id: s.id,
        last_success: dead ? null : new Date(Date.now() - Math.random() * 30_000).toISOString(),
        last_error: dead ? 'HTTP 403 Forbidden' : null,
        last_error_at: dead ? new Date().toISOString() : null,
        success_count: dead ? 0 : 412,
        error_count: dead ? 97 : 1,
        consecutive_failures: dead ? 97 : 0,
        items_seen: dead ? 0 : 3100,
        events_new: dead ? 0 : 210,
        events_merged: dead ? 0 : 34,
        events_suppressed: dead ? 0 : 12,
        latency_p50_secs: dead ? null : 3.4,
        latency_p95_secs: dead ? null : 9.1,
        latency_samples: dead ? 0 : 512,
      };
    });
    json(res, {
      status: DEAD.size ? 'degraded' : 'ok',
      now: new Date().toISOString(),
      started_at: STARTED.toISOString(),
      uptime_secs: Math.round((Date.now() - STARTED.getTime()) / 1000),
      adapters_configured: SOURCES.length,
      adapters_unhealthy: [...DEAD],
      latency: {
        p50_secs: 3.4, p95_secs: 9.1, samples: 512, target_secs: 30,
        within_target: true,
        note: 'observed publication -> ingestion, from source-supplied timestamps only',
      },
      events: { recent_buffered: ring.length, dedup_index: ring.length },
      stream_subscribers: clients.size,
      adapters,
    });
    return;
  }

  res.writeHead(404).end('not found');
}).listen(PORT, () => {
  process.stdout.write(
    `mock vestitor service on http://127.0.0.1:${PORT}\n`
    + `  rate ${RATE_MS}ms · drop ${DROP_EVERY_S || 'never'} · silent ${SILENT} · dead [${[...DEAD].join(', ') || 'none'}]\n`,
  );
});

function json(res, body) {
  res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}
