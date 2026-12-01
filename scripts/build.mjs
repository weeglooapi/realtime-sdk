#!/usr/bin/env node
// Builds dist/: ESM and CommonJS for bundlers (dependencies stay external), the self-contained minified <script> build with a
// content-addressed copy, manifest.json with sizes and SRI hashes, and the type declarations.

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { build } from 'esbuild';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const DIST = join(ROOT, 'dist');
const NAME = 'weegloo-realtime';
const TARGET = 'es2020';
const HASH_LENGTH = 8;

const version = assertVersionsMatch();
rmSync(DIST, { recursive: true, force: true });
await buildForBundlers();
await buildForScriptTag();
writeManifest(version, hashScriptBuild());
emitDeclarations();
console.log(`built ${NAME} ${version}`);

function assertVersionsMatch() {
  const packageVersion = JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8')).version;
  const sourceVersion = readFileSync(join(ROOT, 'src', 'version.ts'), 'utf8').match(/VERSION = '([^']+)'/)?.[1];
  if (packageVersion !== sourceVersion) {
    throw new Error(`package.json is ${packageVersion} but src/version.ts is ${sourceVersion}`);
  }
  return packageVersion;
}

async function buildForBundlers() {
  const shared = { entryPoints: [join(ROOT, 'src', 'index.ts')], bundle: true, packages: 'external', target: TARGET, sourcemap: true };
  await build({ ...shared, format: 'esm', platform: 'neutral', outfile: join(DIST, `${NAME}.mjs`) });
  await build({ ...shared, format: 'cjs', platform: 'node', outfile: join(DIST, `${NAME}.cjs`) });
}

async function buildForScriptTag() {
  await build({
    entryPoints: [join(ROOT, 'src', 'global.ts')],
    bundle: true,
    format: 'iife',
    platform: 'browser',
    target: TARGET,
    minify: true,
    legalComments: 'linked',
    outfile: join(DIST, `${NAME}.min.js`),
  });
}

function hashScriptBuild() {
  const file = `${NAME}.min.js`;
  const bytes = readFileSync(join(DIST, file));
  const hash = createHash('sha256').update(bytes).digest('hex').slice(0, HASH_LENGTH);
  const pinned = `${NAME}.${hash}.min.js`;
  copyFileSync(join(DIST, file), join(DIST, pinned));
  return { file, pinned, bytes: bytes.length, integrity: `sha384-${createHash('sha384').update(bytes).digest('base64')}` };
}

function writeManifest(version, script) {
  const manifest = { name: NAME, version, files: { [script.file]: { pinned: script.pinned, bytes: script.bytes, integrity: script.integrity } } };
  writeFileSync(join(DIST, 'manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
}

function emitDeclarations() {
  const tsc = join(ROOT, 'node_modules', 'typescript', 'bin', 'tsc');
  execFileSync(process.execPath, [tsc, '-p', join(ROOT, 'tsconfig.json'), '--emitDeclarationOnly', '--outDir', DIST], { stdio: 'inherit' });
  rmSync(join(DIST, 'global.d.ts'), { force: true });
}
