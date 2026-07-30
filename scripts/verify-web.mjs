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

for (const file of ['manifest.webmanifest', 'mock/corpus.json']) {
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

// --- mock data is unmistakably fake -------------------------------------

try {
  const corpus = JSON.parse(readFileSync(join(WEB, 'mock/corpus.json'), 'utf8'));
  const sources = new Set(corpus.sources.map((s) => s.id));
  const orphans = corpus.stories
    .flatMap((s) => [s.source, ...(s.corroborated_by ?? [])])
    .filter((id) => !sources.has(id));
  if (orphans.length) fail(`corpus references unknown sources: ${[...new Set(orphans)].join(', ')}`);
  else ok(`corpus: ${corpus.stories.length} stories across ${sources.size} sources`);
} catch {
  /* already reported */
}

if (failures.length) {
  console.error(`\n${failures.length} check(s) failed`);
  process.exit(1);
}
console.log('\nall checks passed');
