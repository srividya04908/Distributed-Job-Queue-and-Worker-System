import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';

function collectJsFiles(dir) {
  const results = [];
  if (!fs.existsSync(dir)) return results;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectJsFiles(full));
    } else if (entry.isFile() && entry.name.endsWith('.js')) {
      results.push(full);
    }
  }
  return results;
}

const files = [
  ...collectJsFiles(path.resolve('src')),
  ...collectJsFiles(path.resolve('tests')),
  ...collectJsFiles(path.resolve('scripts')),
];

let failed = 0;
for (const file of files) {
  const res = spawnSync(process.execPath, ['--check', file], { stdio: 'inherit' });
  if (res.status !== 0) {
    console.error(`Syntax check failed: ${file}`);
    failed += 1;
  }
}

if (failed > 0) {
  process.exit(1);
}
console.log(`Syntax check passed for ${files.length} files.`);
