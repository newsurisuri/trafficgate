import { readFileSync } from 'node:fs';
import { copyFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const hostingPath = root => join(root, '.openai', 'hosting.json');

export function readHostingConfig(root) {
  try {
    return JSON.parse(readFileSync(hostingPath(root), 'utf8'));
  } catch (error) {
    if (error.code === 'ENOENT') return {};
    throw error;
  }
}

export async function writeBuildHostingConfig(root, outputDirectory) {
  try {
    await copyFile(hostingPath(root), join(outputDirectory, 'hosting.json'));
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
    await writeFile(join(outputDirectory, 'hosting.json'), '{}\n');
  }
}
