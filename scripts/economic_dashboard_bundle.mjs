/**
 * Transitional adapter to the reviewed dashboard's existing provider contracts.
 * Execute only against an independently pinned checkout. Baseline mode is offline;
 * explicit refresh mode invokes the reviewed release-aware provider acquisition.
 * Arguments: checkout, repository (owner/name of the dashboard repository, which the
 * manifest records), commit, output[, mode[, baseline directory, parent pin]].
 */
import fs from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const [checkout, repository, expectedCommit, output, mode = 'baseline', baselineDirectory, parentPin] = process.argv.slice(2);
if (!['baseline', 'refresh'].includes(mode)) throw new Error('Invalid bundle mode');
if (!checkout || !output || !/^[a-f0-9]{40}$/.test(expectedCommit || '')) throw new Error('Expected checkout, commit, output');
if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repository || '')) throw new Error('Expected the dashboard repository as owner/name');
const root = path.resolve(checkout);
const commit = execFileSync('git', ['-C', root, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
if (commit !== expectedCommit) throw new Error('Unexpected dashboard checkout');
if (execFileSync('git', ['-C', root, 'status', '--porcelain', '--untracked-files=no'], { encoding: 'utf8' }).trim()) {
  throw new Error('Dashboard checkout must contain only reviewed tracked bytes');
}
const { fullTargets, targetKey } = await import(pathToFileURL(path.join(root, 'scripts/snapshot-targets.js')));
const { readVerifiedVintage } = await import(pathToFileURL(path.join(root, 'scripts/download-data.js')));
if (Boolean(baselineDirectory) !== Boolean(parentPin) ||
    (parentPin && !/^[a-f0-9]{64}$/.test(parentPin))) throw new Error('Invalid parent selection');
if (mode === 'refresh' && !parentPin) throw new Error('Refresh requires an approved parent vintage');
if (parentPin) {
  const baseline = path.resolve(baselineDirectory);
  const bytes = await fs.readFile(path.join(baseline, 'manifest.json'));
  if (sha(bytes) !== parentPin) throw new Error('Parent manifest mismatch');
  const manifest = JSON.parse(bytes);
  const targets = fullTargets();
  if (manifest.schemaVersion !== 1 || manifest.sourceRepository !== repository ||
      manifest.seriesCount !== targets.length || !Array.isArray(manifest.files)) throw new Error('Invalid parent inventory');
  const expected = new Set(targets.flatMap(target => [targetKey(target) + '.csv', targetKey(target) + '.csv.meta.json']));
  const staged = new Map();
  for (const entry of manifest.files) {
    if (!expected.delete(entry.path) || !Number.isInteger(entry.size) ||
        entry.size < 1 || entry.size > 1_000_000) throw new Error('Unexpected parent object');
    const payload = await fs.readFile(path.join(baseline, entry.path));
    if (payload.length !== entry.size || sha(payload) !== entry.sha256) throw new Error('Parent object mismatch');
    staged.set(entry.path, payload);
  }
  if (expected.size) throw new Error('Incomplete parent inventory');
  // Validate every series and guard against reverting the reviewed checkout's history.
  for (const target of targets) {
    const current = await readVerifiedVintage(path.join(root, 'data/csv'), target);
    const incoming = await readVerifiedVintage(baseline, target);
    const years = new Set(incoming.series.map(point => point.year));
    const previousTime = Date.parse(current.metadata.retrievedAt);
    const incomingTime = Date.parse(incoming.metadata.retrievedAt);
    if (incomingTime < previousTime || incomingTime > Date.now() ||
        current.series.some(point => !years.has(point.year)) ||
        (incomingTime === previousTime &&
          (current.csv !== incoming.csv || current.metadataText !== incoming.metadataText))) {
      throw new Error('Parent would revert reviewed baseline: ' + targetKey(target));
    }
  }
  for (const [name, payload] of staged) await fs.writeFile(path.join(root, 'data/csv', name), payload);
}
if (mode === 'refresh') {
  // Reuse the pinned release policy and parsers, never unreviewed branch code.
  // Refresh only the disposable checkout; platform publication follows verification.
  execFileSync(process.execPath, [path.join(root, 'scripts/download-data.js'), '--require-complete'], {
    cwd: root, stdio: ['ignore', process.stderr, process.stderr]
  });
}
const inventory = [];
const destination = path.resolve(output);
await fs.mkdir(destination, { recursive: false });
for (const target of fullTargets()) {
  const vintage = await readVerifiedVintage(path.join(root, 'data/csv'), target);
  const key = targetKey(target);
  const csv = Buffer.from(vintage.csv), sidecar = Buffer.from(vintage.metadataText);
  for (const [suffix, bytes] of [['.csv', csv], ['.csv.meta.json', sidecar]]) {
    const name = key + suffix;
    const filename = path.join(destination, name);
    await fs.mkdir(path.dirname(filename), { recursive: true });
    await fs.writeFile(filename, bytes, { flag: 'wx' });
    inventory.push({ path: name, sha256: sha(bytes), size: bytes.length });
  }
}
const manifest = { schemaVersion: 1, sourceRepository: repository,
  sourceCommit: commit, ...(parentPin ? { parentManifestSha256: parentPin } : {}), seriesCount: inventory.length / 2, files: inventory };
const bytes = Buffer.from(JSON.stringify(manifest, null, 2) + '\n');
await fs.writeFile(path.join(destination, 'manifest.json'), bytes, { flag: 'wx' });
console.log(JSON.stringify({ seriesCount: manifest.seriesCount, manifestSha256: sha(bytes), parentManifestSha256: parentPin || null }));
