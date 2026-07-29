/**
 * Time: local vs US market time, the cash-session state machine, and the
 * client/server clock-skew correction.
 *
 * Every latency number on the screen is a subtraction between a server-stamped
 * time and a client-stamped time. If the client clock is off by ten seconds,
 * every one of those numbers is a lie in the same direction — which is worse
 * than showing nothing. So skew is measured against the server's own `now`
 * and corrected for, and a skew too large to hide is surfaced in the footer.
 */

const ET = 'America/New_York';

/* ── clock skew ─────────────────────────────────────────────────────────── */

let skewMs = 0;

/** Skew below this is measurement noise, not a wrong clock. */
const SKEW_DEADBAND_MS = 1500;

/**
 * Fold in an observation of the server's wall clock.
 * @param {number} serverNowMs  server-reported time
 * @param {number} rttMs        round trip of the request that carried it
 */
export function observeServerTime(serverNowMs, rttMs) {
  // The server stamped `now` somewhere inside the round trip; the midpoint is
  // the least-wrong assumption available without a real time protocol.
  const raw = serverNowMs - (Date.now() - rttMs / 2);
  skewMs = Math.abs(raw) < SKEW_DEADBAND_MS ? 0 : raw;
}

export function getSkewMs() {
  return skewMs;
}

/** Client's best estimate of the server's clock, in ms. */
export function serverNow() {
  return Date.now() + skewMs;
}

/* ── formatting ─────────────────────────────────────────────────────────── */

const fmtLocalTime = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});

const fmtEtTime = new Intl.DateTimeFormat('en-US', {
  timeZone: ET, hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});

const fmtEtZone = new Intl.DateTimeFormat('en-US', {
  timeZone: ET, timeZoneName: 'short',
});

const fmtEtParts = new Intl.DateTimeFormat('en-US', {
  timeZone: ET, hourCycle: 'h23', weekday: 'short',
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit',
});

export const localTime = (d) => fmtLocalTime.format(d);
export const etTime = (d) => fmtEtTime.format(d);

/** "EDT" / "EST". */
export function etZone(d) {
  const p = fmtEtZone.formatToParts(d).find((x) => x.type === 'timeZoneName');
  return p ? p.value : 'ET';
}

/** Wall-clock fields as they read in New York. */
function etFields(d) {
  const out = {};
  for (const p of fmtEtParts.formatToParts(d)) out[p.type] = p.value;
  return {
    ymd: `${out.year}-${out.month}-${out.day}`,
    weekday: out.weekday,
    minutes: Number(out.hour) * 60 + Number(out.minute),
    seconds: Number(out.second),
    year: Number(out.year),
  };
}

/* ── the NYSE calendar ──────────────────────────────────────────────────── */

/**
 * Full closures and 13:00 ET early closes.
 *
 * This is a hand-maintained table, and it is the one thing on this screen that
 * silently rots: come January it will quietly start calling a holiday a normal
 * session. So the coverage window is explicit, and once the clock runs past it
 * the session badge degrades to a visible "?" instead of guessing. Extend from
 * the NYSE published calendar, don't infer.
 */
const CALENDAR_YEARS = [2026, 2027];

const HOLIDAYS = new Set([
  // 2026
  '2026-01-01', // New Year's Day
  '2026-01-19', // MLK Jr. Day
  '2026-02-16', // Washington's Birthday
  '2026-04-03', // Good Friday
  '2026-05-25', // Memorial Day
  '2026-06-19', // Juneteenth
  '2026-07-03', // Independence Day (observed; Jul 4 is a Saturday)
  '2026-09-07', // Labor Day
  '2026-11-26', // Thanksgiving
  '2026-12-25', // Christmas
  // 2027
  '2027-01-01', // New Year's Day
  '2027-01-18', // MLK Jr. Day
  '2027-02-15', // Washington's Birthday
  '2027-03-26', // Good Friday
  '2027-05-31', // Memorial Day
  '2027-06-18', // Juneteenth (observed; Jun 19 is a Saturday)
  '2027-07-05', // Independence Day (observed; Jul 4 is a Sunday)
  '2027-09-06', // Labor Day
  '2027-11-25', // Thanksgiving
  '2027-12-24', // Christmas (observed; Dec 25 is a Saturday)
]);

/** 13:00 ET close; after-hours then runs to 17:00 rather than 20:00. */
const EARLY_CLOSES = new Set([
  '2026-11-27', // day after Thanksgiving
  '2026-12-24', // Christmas Eve
  '2027-11-26', // day after Thanksgiving
]);

const PRE_OPEN = 4 * 60;        // 04:00 ET
const CASH_OPEN = 9 * 60 + 30;  // 09:30 ET
const CASH_CLOSE = 16 * 60;     // 16:00 ET
const EARLY_CLOSE = 13 * 60;    // 13:00 ET
const POST_CLOSE = 20 * 60;     // 20:00 ET

/**
 * @typedef {{phase:'open'|'pre'|'post'|'closed'|'unknown', label:string,
 *            nextLabel:string, secsToNext:number|null, early:boolean}} Session
 */

/**
 * State of the US cash session at `d`.
 * @param {Date} d
 * @returns {Session}
 */
export function session(d) {
  const f = etFields(d);

  if (!CALENDAR_YEARS.includes(f.year)) {
    return {
      phase: 'unknown', early: false, secsToNext: null,
      label: 'SESSION ?', nextLabel: `no NYSE calendar for ${f.year}`,
    };
  }

  const weekend = f.weekday === 'Sat' || f.weekday === 'Sun';
  const holiday = HOLIDAYS.has(f.ymd);
  if (weekend || holiday) {
    return {
      phase: 'closed', early: false, secsToNext: null,
      label: holiday ? 'HOLIDAY' : 'CLOSED',
      nextLabel: holiday ? 'exchange holiday' : 'weekend',
    };
  }

  const early = EARLY_CLOSES.has(f.ymd);
  const close = early ? EARLY_CLOSE : CASH_CLOSE;
  const post = early ? EARLY_CLOSE + 4 * 60 : POST_CLOSE;
  const m = f.minutes;

  /** Seconds from now until ET minute-of-day `target`. */
  const until = (target) => (target - m) * 60 - f.seconds;

  if (m < PRE_OPEN) {
    return { phase: 'closed', early, label: 'CLOSED', nextLabel: 'pre-market in', secsToNext: until(PRE_OPEN) };
  }
  if (m < CASH_OPEN) {
    return { phase: 'pre', early, label: 'PRE-MARKET', nextLabel: 'cash open in', secsToNext: until(CASH_OPEN) };
  }
  if (m < close) {
    return { phase: 'open', early, label: early ? 'CASH OPEN·½' : 'CASH OPEN', nextLabel: 'close in', secsToNext: until(close) };
  }
  if (m < post) {
    return { phase: 'post', early, label: 'AFTER HOURS', nextLabel: 'ends in', secsToNext: until(post) };
  }
  return { phase: 'closed', early, label: 'CLOSED', nextLabel: 'pre-market in', secsToNext: until(PRE_OPEN + 24 * 60) };
}

/* ── duration formatting ────────────────────────────────────────────────── */

/** Compact, fixed-ish width: 940ms, 4.2s, 3m12s, 5h04m, 3d. */
export function dur(ms) {
  if (ms == null || !Number.isFinite(ms)) return '—';
  const neg = ms < 0;
  const s = Math.abs(ms) / 1000;
  let out;
  if (s < 1) out = `${Math.round(s * 1000)}ms`;
  else if (s < 10) out = `${s.toFixed(1)}s`;
  else if (s < 60) out = `${Math.round(s)}s`;
  else if (s < 3600) out = `${Math.floor(s / 60)}m${String(Math.round(s % 60)).padStart(2, '0')}s`;
  else if (s < 86400) out = `${Math.floor(s / 3600)}h${String(Math.floor((s % 3600) / 60)).padStart(2, '0')}m`;
  else out = `${Math.floor(s / 86400)}d`;
  return neg ? `-${out}` : out;
}

/** Coarser form for countdowns: 4h19m, 12m, 45s. */
export function countdown(secs) {
  if (secs == null || !Number.isFinite(secs) || secs < 0) return '';
  if (secs < 60) return `${Math.floor(secs)}s`;
  if (secs < 3600) return `${Math.floor(secs / 60)}m`;
  return `${Math.floor(secs / 3600)}h${String(Math.floor((secs % 3600) / 60)).padStart(2, '0')}m`;
}
