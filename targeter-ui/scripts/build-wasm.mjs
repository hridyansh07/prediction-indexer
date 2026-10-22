// Builds the research series module (wasm/research-series) for the browser and for Node.
//
//   pkg/       wasm-bindgen --target web     (the site's worker)
//   pkg-node/  wasm-bindgen --target nodejs  (the e2e's independent readout oracle)
//
// Needs `rustup target add wasm32-unknown-unknown` and wasm-bindgen-cli 0.2.129.
// CARGO_TARGET_DIR is honoured when set.
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ui = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const crate = path.join(ui, 'wasm/research-series');
const targetDir = process.env.CARGO_TARGET_DIR
  ? path.resolve(process.env.CARGO_TARGET_DIR)
  : path.join(crate, 'target');
const run = (command, args) =>
  execFileSync(command, args, { cwd: ui, stdio: 'inherit' });

run('cargo', [
  'build',
  '--manifest-path',
  path.join(crate, 'Cargo.toml'),
  '--release',
  '--target',
  'wasm32-unknown-unknown',
]);
const wasm = path.join(
  targetDir,
  'wasm32-unknown-unknown/release/research_series.wasm',
);
for (const [target, out] of [
  ['web', 'pkg'],
  ['nodejs', 'pkg-node'],
]) {
  const dir = path.join(crate, out);
  run('wasm-bindgen', ['--target', target, '--out-dir', dir, wasm]);
}
// This package is "type": "module"; the nodejs target is CommonJS.
mkdirSync(path.join(crate, 'pkg-node'), { recursive: true });
writeFileSync(
  path.join(crate, 'pkg-node/package.json'),
  '{"type":"commonjs"}\n',
);
