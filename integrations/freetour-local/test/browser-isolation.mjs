import { existsSync, readFileSync } from 'node:fs';
import { isAbsolute, relative, resolve, sep } from 'node:path';

const forbiddenPaths = [
  '/Users', '/run/host-services', '/run/desktop/mnt/host', '/mnt/host',
  '/var/run/docker.sock', '/run/docker.sock', '/tmp/.X11-unix', '/tmp/.X11-unix/X0',
  '/run/user', '/dev/dri',
];

export function isolationError({ platform, env, exists = existsSync, readFile = readFileSync }) {
  if (env.TRAFFICGATE_BROWSER_TESTS === undefined) return null;
  if (env.TRAFFICGATE_BROWSER_TESTS !== 'true') return 'TRAFFICGATE_BROWSER_TESTS must be exactly true when set';
  if (platform !== 'linux') return 'Browser E2E requires Linux isolation';
  if (env.TRAFFICGATE_ISOLATED_BROWSER_TESTS !== 'true') return 'Browser E2E requires TRAFFICGATE_ISOLATED_BROWSER_TESTS=true';
  if (env.TRAFFICGATE_ISOLATION_ATTESTATION !== 'internal-container-v1') return 'Browser E2E requires the internal-container isolation attestation';
  if (!isAbsolute(env.TRAFFICGATE_CHROME_BIN ?? '')) return 'Browser E2E requires an absolute TRAFFICGATE_CHROME_BIN';
  if (env.HOME !== '/home/tgtest') return 'Browser E2E requires the isolated /home/tgtest home';
  const cwd = resolve(env.PWD ?? process.cwd());
  const work = relative('/work', cwd);
  if (work.startsWith(`..${sep}`) || work === '..' || isAbsolute(work)) return 'Browser E2E must run from the isolated /work tree';
  if (!exists('/.dockerenv')) return 'Browser E2E requires a container runtime';
  const mountedHostPaths = forbiddenPaths.filter(path => exists(path));
  if (mountedHostPaths.length) return `Browser E2E rejects host mounts or sockets: ${mountedHostPaths.join(', ')}`;
  try {
    const mountInfo = readFile('/proc/self/mountinfo', 'utf8');
    if (/\s(?:\/Users|\/home(?:\/[^\s]+)?|\/mnt\/host|\/run\/host-services|\/run\/desktop\/mnt\/host|\/tmp\/\.X11-unix|\/run\/user)(?:\/|\s)/.test(mountInfo)) {
      return 'Browser E2E rejects host home, GUI, or user-session mounts';
    }
    if (!exists('/.dockerenv') && !exists('/run/.containerenv')) {
      return 'Browser E2E cannot verify container isolation';
    }
  } catch {
    return 'Browser E2E cannot inspect container isolation';
  }
  return null;
}

const requested = process.env.TRAFFICGATE_BROWSER_TESTS === 'true';
const error = isolationError({ platform: process.platform, env: process.env });
if (error) throw new Error(error);

export const browserEnabled = requested;
export const chrome = requested ? process.env.TRAFFICGATE_CHROME_BIN : undefined;
