import * as esbuild from 'esbuild';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const dist = path.join(__dirname, 'dist');
fs.mkdirSync(dist, {recursive: true});

fs.copyFileSync(
  path.join(__dirname, 'public', 'index.html'),
  path.join(dist, 'index.html'),
);
fs.copyFileSync(
  path.join(__dirname, 'public', 'styles.css'),
  path.join(dist, 'styles.css'),
);

await esbuild.build({
  entryPoints: [path.join(__dirname, 'src', 'main.ts')],
  bundle: true,
  outfile: path.join(dist, 'main.js'),
  format: 'esm',
  platform: 'browser',
  target: ['es2020'],
  sourcemap: true,
  logLevel: 'info',
});

await esbuild.build({
  entryPoints: [
    path.join(
      __dirname,
      '../../packages/client/src/shared-worker.ts',
    ),
  ],
  bundle: true,
  outfile: path.join(dist, 'shared-worker.js'),
  format: 'esm',
  platform: 'browser',
  target: ['es2020'],
  sourcemap: true,
  logLevel: 'info',
});

console.log('demo-web built →', dist);
