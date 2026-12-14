import { readFileSync } from 'node:fs';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const CLI_VERSIONS_MANIFEST = JSON.parse(readFileSync(new URL('./cli-versions.json', import.meta.url), 'utf8'));

export const CLI_VERSIONS = CLI_VERSIONS_MANIFEST.versions;
export const DEFAULT_CLI_VERSION = CLI_VERSIONS_MANIFEST.default;
export const CLI_COMMIT = CLI_VERSIONS[DEFAULT_CLI_VERSION].commit;

export function resolveCliSpec(requestedVersion = process.env.LIVESYNC_CLI_VERSION) {
  const requested = requestedVersion?.trim() || '';
  const version = requested || DEFAULT_CLI_VERSION;
  if (!/^[0-9A-Za-z._-]+$/.test(version) || version.includes('..')) {
    throw new Error(`Invalid LIVESYNC_CLI_VERSION: ${version}`);
  }
  const pinned = CLI_VERSIONS[version] ?? null;
  if (!pinned && process.env.LIVESYNC_CLI_ALLOW_UNPINNED !== '1') {
    const known = Object.keys(CLI_VERSIONS).join(', ');
    throw new Error(
      `Unpinned LIVESYNC_CLI_VERSION "${version}". Known pinned versions: ${known}. ` +
        'Set LIVESYNC_CLI_ALLOW_UNPINNED=1 to test an unpinned upstream tag.',
    );
  }
  const source = resolve(process.env.LIVESYNC_CLI_SOURCE ?? `.local/e2e/livesync-cli-${version}`);
  const evidence = resolve(
    process.env.LIVESYNC_CLI_EVIDENCE_DIR ?? (requested ? `.local/e2e/cli-evidence-${version}` : '.local/e2e/cli-evidence'),
  );
  return {
    version,
    pinned,
    expectedCommit: pinned?.commit ?? null,
    expectedSharedCore: pinned?.sharedCore ?? null,
    source,
    evidence,
  };
}

export async function prepareCli(specOrVersion = process.env.LIVESYNC_CLI_VERSION) {
  const spec =
    specOrVersion && typeof specOrVersion === 'object' ? specOrVersion : resolveCliSpec(specOrVersion);
  const { version, expectedCommit, expectedSharedCore, source, evidence } = spec;
  await mkdir(evidence, { recursive: true });
  const environment = { ...process.env, GIT_TERMINAL_PROMPT: '0' };
  const run = async (command, args) =>
    (await exec(command, args, { cwd: source, env: environment, timeout: 180_000, maxBuffer: 16 * 1024 * 1024 }))
      .stdout;
  if (!(await readFile(join(source, 'package.json')).catch(() => null))) {
    await mkdir(resolve('.local/e2e'), { recursive: true });
    await exec(
      'git',
      ['clone', '--depth', '1', '--branch', version, 'https://github.com/vrtmrz/obsidian-livesync.git', source],
      { env: environment, timeout: 120_000 },
    );
  }
  const commit = (await run('git', ['rev-parse', 'HEAD'])).trim();
  const dirty = (await run('git', ['status', '--porcelain'])).trim();
  if (dirty || (expectedCommit && commit !== expectedCommit)) {
    throw new Error(
      `Official CLI checkout at ${source} must match the clean ${version} source` +
        (expectedCommit ? ` (expected ${expectedCommit}, got ${commit})` : ''),
    );
  }
  const receiptPath = join(evidence, 'official-cli-build.json');
  const receipt = JSON.parse(await readFile(receiptPath, 'utf8').catch(() => '{}'));
  if (
    receipt.tag !== version ||
    receipt.commit !== commit ||
    receipt.source !== source ||
    !(await readFile(join(source, 'src/apps/cli/dist/index.cjs')).catch(() => null))
  ) {
    const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
    const installed = await run(npm, ['ci', '--cache', resolve('.local/e2e/npm-cache')]);
    const built = await run(npm, ['run', 'build', '-w', 'self-hosted-livesync-cli']);
    await writeFile(join(evidence, 'official-cli-build.log'), installed + built);
    const core = JSON.parse(
      await readFile(join(source, 'node_modules/@vrtmrz/livesync-commonlib/package.json'), 'utf8'),
    );
    await writeFile(
      receiptPath,
      JSON.stringify({ source, commit, tag: version, sharedCore: core.version, node: process.version }),
    );
  }
  return {
    version,
    expectedSharedCore,
    source,
    evidence,
    executable: join(source, 'src/apps/cli/dist/index.cjs'),
    receipt: JSON.parse(await readFile(receiptPath, 'utf8')),
  };
}

if (process.argv[1] === new URL(import.meta.url).pathname) {
  console.log(JSON.stringify((await prepareCli()).receipt));
}
