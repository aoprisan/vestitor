#!/usr/bin/env node
/**
 * Development server: serves ./web and proxies the Phase 1 API onto the same
 * origin.
 *
 * This exists because the service binds loopback and sends no CORS headers, so
 * a browser will refuse a cross-origin /stream. Same-origin is also how this
 * should be deployed for real (see README.md), which makes this proxy a faithful
 * rehearsal of production rather than a workaround that hides a difference.
 *
 * Against a remote VPS, tunnel first, then point the proxy at the tunnel:
 *   ssh -N -L 8787:127.0.0.1:8787 you@vps
 *   node web/dev-proxy.mjs
 *
 * Node 18+. No dependencies.
 */

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Readable } from 'node:stream';

const ROOT = resolve(fileURLToPath(new URL('.', import.meta.url)));

const args = new Map();
for (let i = 2; i < process.argv.length; i += 2) {
  args.set(process.argv[i].replace(/^--/, ''), process.argv[i + 1]);
}
const PORT = Number(args.get('port') || process.env.PORT || 5173);
const UPSTREAM = (args.get('upstream') || process.env.UPSTREAM || 'http://127.0.0.1:8787')
  .replace(/\/+$/, '');

/** Only the three read-only endpoints Phase 1 exposes. Nothing else is forwarded. */
const PROXIED = new Set(['/stream', '/recent', '/health']);

const TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.json': 'application/json; charset=utf-8',
  '.webmanifest': 'application/manifest+json; charset=utf-8',
};

const server = createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);

  if (PROXIED.has(url.pathname)) {
    await proxy(url, req, res);
    return;
  }
  await serveStatic(url.pathname, res);
});

async function proxy(url, req, res) {
  const target = `${UPSTREAM}${url.pathname}${url.search}`;
  const ac = new AbortController();
  // A client that navigates away must not leave an SSE fetch running upstream.
  req.on('close', () => ac.abort());

  try {
    const upstream = await fetch(target, {
      headers: { Accept: req.headers.accept || '*/*' },
      signal: ac.signal,
    });

    res.writeHead(upstream.status, {
      'content-type': upstream.headers.get('content-type') || 'application/octet-stream',
      'cache-control': 'no-store',
      // Nothing between here and the browser may buffer an event stream.
      'x-accel-buffering': 'no',
    });
    res.flushHeaders?.();

    if (!upstream.body) { res.end(); return; }

    // The upstream dying mid-stream is the normal case here, not an edge case:
    // it is what happens every time the service restarts. Without these
    // handlers the readable emits an unhandled 'error' and takes the whole
    // proxy down with it — which then looks exactly like a client bug.
    const body = Readable.fromWeb(upstream.body);
    body.on('error', () => { res.destroy(); });
    res.on('close', () => { body.destroy(); });
    res.on('error', () => { body.destroy(); });
    body.pipe(res);
  } catch (err) {
    if (ac.signal.aborted || res.headersSent) { res.destroy(); return; }
    res.writeHead(502, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'upstream unreachable', upstream: UPSTREAM, detail: String(err?.message || err) }));
  }
}

async function serveStatic(pathname, res) {
  const rel = normalize(decodeURIComponent(pathname === '/' ? '/index.html' : pathname));
  const file = join(ROOT, rel);
  // normalize() collapses ".." before this check, so anything escaping ROOT is
  // rejected rather than read.
  if (!file.startsWith(ROOT + sep) && file !== ROOT) {
    res.writeHead(403).end('forbidden');
    return;
  }
  try {
    const body = await readFile(file);
    res.writeHead(200, {
      'content-type': TYPES[extname(file)] || 'application/octet-stream',
      'cache-control': 'no-store',
    });
    res.end(body);
  } catch {
    res.writeHead(404, { 'content-type': 'text/plain' }).end('not found');
  }
}

server.listen(PORT, () => {
  process.stdout.write(
    `vestitor web  http://localhost:${PORT}\n`
    + `proxying /stream /recent /health -> ${UPSTREAM}\n`,
  );
});
