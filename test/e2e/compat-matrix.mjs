// Resolves the LiveSync CLI compatibility matrix and optional upstream canary tag
// for `.github/workflows/e2e-compat.yml` (and local dry-runs).
import { appendFileSync } from 'node:fs';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { CLI_VERSIONS, DEFAULT_CLI_VERSION, resolveCliSpec } from './prepare-cli.mjs';

const exec = promisify(execFile);
const UPSTREAM_REPO = 'https://github.com/vrtmrz/obsidian-livesync.git';
const SEMVER_RE = /^(\d+)\.(\d+)\.(\d+)$/;

export function compareSemver(a, b) {
  const ma = SEMVER_RE.exec(a);
  const mb = SEMVER_RE.exec(b);
  if (!ma || !mb) return a.localeCompare(b);
  for (let i = 1; i <= 3; i += 1) {
    const diff = Number(ma[i]) - Number(mb[i]);
    if (diff !== 0) return diff;
  }
  return 0;
}

export function findLatestUpstreamTag(lsRemoteStdout) {
  const tags = [];
  for (const line of lsRemoteStdout.split('\n')) {
    const parts = line.trim().split(/\s+/);
    const ref = parts[1];
    if (!ref || !ref.startsWith('refs/tags/')) continue;
    const tag = ref.slice('refs/tags/'.length);
    if (SEMVER_RE.test(tag)) tags.push(tag);
  }
  tags.sort(compareSemver);
  return tags.at(-1) ?? null;
}

export function selectCanaryVersion(latestUpstreamTag, pinnedVersions = Object.keys(CLI_VERSIONS)) {
  if (!latestUpstreamTag || !SEMVER_RE.test(latestUpstreamTag)) return '';
  if (pinnedVersions.includes(latestUpstreamTag)) return '';
  const maxPinned = [...pinnedVersions].filter((v) => SEMVER_RE.test(v)).sort(compareSemver).at(-1);
  if (maxPinned && compareSemver(latestUpstreamTag, maxPinned) <= 0) return '';
  return latestUpstreamTag;
}

async function fetchLastSuccessfulScheduleSha({ repo, token, workflowFile, branch }) {
  if (!repo || !token) return null;
  const url = `https://api.github.com/repos/${repo}/actions/workflows/${encodeURIComponent(workflowFile)}/runs?branch=${encodeURIComponent(branch)}&event=schedule&status=success&per_page=1`;
  const response = await fetch(url, {
    headers: {
      Accept: 'application/vnd.github+json',
      Authorization: `Bearer ${token}`,
      'X-GitHub-Api-Version': '2022-11-28',
    },
  });
  if (!response.ok) return null;
  const data = await response.json();
  return data.workflow_runs?.[0]?.head_sha ?? null;
}

async function fetchLatestUpstreamTag() {
  const { stdout } = await exec('git', ['ls-remote', '--tags', '--refs', UPSTREAM_REPO], {
    env: { ...process.env, GIT_TERMINAL_PROMPT: '0' },
    timeout: 30_000,
    maxBuffer: 4 * 1024 * 1024,
  });
  return findLatestUpstreamTag(stdout);
}

export async function planCompatRun(env = process.env) {
  const eventName = env.GITHUB_EVENT_NAME || 'workflow_dispatch';
  const requestedVersion = (env.INPUT_CLI_VERSION || '').trim();
  const allowUnpinned = env.INPUT_ALLOW_UNPINNED === 'true' || env.INPUT_ALLOW_UNPINNED === '1';
  const wantCanary = env.INPUT_RUN_CANARY !== 'false';
  const pinnedVersions = Object.keys(CLI_VERSIONS).sort(compareSemver);

  let versions = [];
  let runMatrix = false;
  let matrixReason = '';

  if (requestedVersion) {
    // Validate syntax and pinning policy upfront (throws on invalid/unpinned unless opted in).
    const prevAllow = process.env.LIVESYNC_CLI_ALLOW_UNPINNED;
    if (allowUnpinned) process.env.LIVESYNC_CLI_ALLOW_UNPINNED = '1';
    try {
      resolveCliSpec(requestedVersion);
    } finally {
      if (prevAllow === undefined) delete process.env.LIVESYNC_CLI_ALLOW_UNPINNED;
      else process.env.LIVESYNC_CLI_ALLOW_UNPINNED = prevAllow;
    }
    versions = [requestedVersion];
    runMatrix = true;
    matrixReason = `manual single-version run (${requestedVersion})`;
  } else if (eventName === 'schedule') {
    const currentSha = env.GITHUB_SHA || '';
    const lastSuccessSha = await fetchLastSuccessfulScheduleSha({
      repo: env.GITHUB_REPOSITORY,
      token: env.GITHUB_TOKEN,
      workflowFile: env.COMPAT_WORKFLOW_FILE || 'e2e-compat.yml',
      branch: env.COMPAT_BRANCH || 'main',
    }).catch(() => null);
    if (currentSha && lastSuccessSha && lastSuccessSha === currentSha) {
      versions = [];
      runMatrix = false;
      matrixReason = `skipped: main HEAD (${currentSha.slice(0, 7)}) already passed last scheduled run`;
    } else {
      versions = pinnedVersions;
      runMatrix = true;
      matrixReason = lastSuccessSha
        ? `main advanced (${lastSuccessSha.slice(0, 7)} -> ${currentSha.slice(0, 7)})`
        : 'no prior scheduled success recorded';
    }
  } else {
    versions = pinnedVersions;
    runMatrix = true;
    matrixReason = `manual full pinned matrix (${pinnedVersions.join(', ')})`;
  }

  let latestUpstreamTag = null;
  let canaryVersion = '';
  let canaryReason = 'disabled';
  if (wantCanary && !requestedVersion) {
    latestUpstreamTag = await fetchLatestUpstreamTag();
    canaryVersion = selectCanaryVersion(latestUpstreamTag, pinnedVersions);
    canaryReason = canaryVersion
      ? `new upstream release detected: ${canaryVersion}`
      : `no unpinned release newer than ${pinnedVersions.at(-1)} (latest upstream: ${latestUpstreamTag ?? 'unknown'})`;
  }

  return {
    runMatrix,
    versions,
    allowUnpinned,
    matrixReason,
    latestUpstreamTag,
    canaryVersion,
    runCanary: Boolean(canaryVersion),
    canaryReason,
  };
}

if (process.argv[1] === new URL(import.meta.url).pathname) {
  const plan = await planCompatRun();
  console.log(JSON.stringify(plan, null, 2));
  if (process.env.GITHUB_OUTPUT) {
    // Keep `versions` non-empty even when `run_matrix=false` so GitHub Actions never
    // rejects an empty matrix vector before evaluating the job-level `if` condition.
    const matrixVersions = plan.runMatrix ? plan.versions : [DEFAULT_CLI_VERSION];
    const lines = [
      `run_matrix=${plan.runMatrix}`,
      `versions=${JSON.stringify(matrixVersions)}`,
      `allow_unpinned=${plan.allowUnpinned ? '1' : '0'}`,
      `run_canary=${plan.runCanary}`,
      `canary_version=${plan.canaryVersion}`,
    ];
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join('\n')}\n`);
  }
}
