/**
 * The one config field the brief allows: where the Phase 1 service lives.
 * No auth, no accounts, no profiles.
 */

const KEY = 'vestitor.config.v1';

const DEFAULTS = Object.freeze({
  /** Blank = same origin. See web/README.md on why that is the default. */
  endpoint: '',
  /** Events pulled from /recent after every connect, to close the gap a drop leaves. */
  backfill: 100,
});

let current = load();

function load() {
  try {
    const raw = localStorage.getItem(KEY);
    if (!raw) return { ...DEFAULTS };
    const parsed = JSON.parse(raw);
    return {
      endpoint: normalizeEndpoint(String(parsed.endpoint ?? DEFAULTS.endpoint)),
      backfill: clampBackfill(parsed.backfill),
    };
  } catch {
    // Corrupt or unreadable storage must not take the surface down with it.
    return { ...DEFAULTS };
  }
}

export function getConfig() {
  return { ...current };
}

export function setConfig(patch) {
  current = {
    endpoint: normalizeEndpoint(patch.endpoint ?? current.endpoint),
    backfill: clampBackfill(patch.backfill ?? current.backfill),
  };
  try {
    localStorage.setItem(KEY, JSON.stringify(current));
  } catch { /* private mode: run with it in memory */ }
  return { ...current };
}

function clampBackfill(v) {
  const n = Number(v);
  if (!Number.isFinite(n)) return DEFAULTS.backfill;
  return Math.max(0, Math.min(1000, Math.round(n)));
}

function normalizeEndpoint(v) {
  return String(v || '').trim().replace(/\/+$/, '');
}

/** Absolute or same-origin URL for a service path. */
export function apiUrl(path) {
  const base = current.endpoint;
  return base ? `${base}${path}` : path;
}

/** What to show in the footer when the endpoint is implicit. */
export function endpointLabel() {
  return current.endpoint || `${location.origin} (same origin)`;
}
