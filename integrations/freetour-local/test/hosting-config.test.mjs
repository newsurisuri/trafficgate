import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { readHostingConfig, writeBuildHostingConfig } from '../scripts/vite/hosting-config.mjs';

async function fixture(run) {
  const root = await mkdtemp(path.join(os.tmpdir(), 'trafficgate-hosting-config-'));
  try {
    const output = path.join(root, 'dist', '.openai');
    await mkdir(output, { recursive: true });
    await run(root, output);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

test('a clean project builds with an empty hosting configuration', async () => {
  await fixture(async (root, output) => {
    assert.deepEqual(readHostingConfig(root), {});
    await writeBuildHostingConfig(root, output);
    assert.deepEqual(JSON.parse(await readFile(path.join(output, 'hosting.json'), 'utf8')), {});
    await assert.rejects(readFile(path.join(root, '.openai', 'hosting.json')), { code: 'ENOENT' });
  });
});

test('an existing hosting configuration retains its bindings and build artifact', async () => {
  await fixture(async (root, output) => {
    await mkdir(path.join(root, '.openai'));
    const original = '{"d1":"TEST_DB","r2":"TEST_BUCKET","synthetic":true}\n';
    await writeFile(path.join(root, '.openai', 'hosting.json'), original);
    assert.deepEqual(readHostingConfig(root), { d1: 'TEST_DB', r2: 'TEST_BUCKET', synthetic: true });
    await writeBuildHostingConfig(root, output);
    assert.equal(await readFile(path.join(output, 'hosting.json'), 'utf8'), original);
    assert.equal(await readFile(path.join(root, '.openai', 'hosting.json'), 'utf8'), original);
  });
});

test('invalid or unreadable configuration is not silently treated as missing', async () => {
  await fixture(async root => {
    await mkdir(path.join(root, '.openai'));
    await writeFile(path.join(root, '.openai', 'hosting.json'), '{invalid');
    assert.throws(() => readHostingConfig(root), SyntaxError);
    await rm(path.join(root, '.openai', 'hosting.json'));
    await mkdir(path.join(root, '.openai', 'hosting.json'));
    assert.throws(() => readHostingConfig(root), { code: 'EISDIR' });
  });
});
