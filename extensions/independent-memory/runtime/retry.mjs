import { spawn } from 'node:child_process';
import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';

export const RETRY_DELAYS_SECONDS = [60, 300, 900];
const CONSOLIDATION_MODEL = 'chatflow/gpt-6.1-sol';
const JOB_SQL = "SELECT * FROM jobs WHERE kind='memory_consolidate_global' AND job_key='global'";
const DEFAULT_HOME = '/Users/tufu/.codex';
const nowSeconds = () => Math.floor(Date.now() / 1000);
const sleep = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));

export function retryPlan(job, previous = {}, now = nowSeconds()) {
  if (!job) return { status: 'idle', attempts: 0 };
  if (job.status === 'done') return { status: 'done', attempts: 0 };
  if (job.status === 'running') return { ...previous, status: 'running' };
  if (!['error', 'pending'].includes(job.status) || !job.last_error) {
    return { ...previous, status: 'idle' };
  }
  const cycle = `${job.input_watermark}:${job.last_success_watermark}`;
  const sameCycle = previous.cycle === cycle && previous.status !== 'done';
  const attempts = sameCycle ? previous.attempts ?? 0 : 0;
  const failedAt = Math.max(
    job.finished_at ?? now, sameCycle ? previous.lastAttemptFinishedAt ?? 0 : 0,
  );
  const state = {
    ...(sameCycle ? previous : {}), cycle, attempts,
    lastError: job.last_error,
  };
  if (attempts >= RETRY_DELAYS_SECONDS.length) return { ...state, status: 'exhausted' };
  const nextRetryAt = failedAt + RETRY_DELAYS_SECONDS[attempts];
  return { ...state, nextRetryAt, status: now < nextRetryAt ? 'waiting' : 'due' };
}

export function sessionOverrides(baseUrl = 'http://127.0.0.1:8787/v1') {
  return {
    model_provider: 'memory_retry_router',
    model: CONSOLIDATION_MODEL,
    'model_providers.memory_retry_router': {
      name: 'Memory retry via MixRouter',
      base_url: baseUrl,
      wire_api: 'responses',
      env_key: 'CODEX_MEMORY_RETRY_TOKEN',
      request_max_retries: 0,
      stream_max_retries: 0,
      requires_openai_auth: false,
      supports_websockets: false,
    },
    'features.memories': true,
    'features.apps': false,
    'features.plugins': false,
    'features.multi_agent': false,
    'features.hooks': false,
    'memories.model_provider': 'memory_retry_router',
    'memories.version': 'v1',
    'memories.dual_write': false,
    'memories.generate_memories': false,
    'memories.use_memories': false,
    'memories.max_rollout_age_days': 0,
    'memories.min_rollout_idle_hours': 48,
    'memories.extract_model': CONSOLIDATION_MODEL,
    'memories.consolidation_model': CONSOLIDATION_MODEL,
  };
}

export async function assertConsolidationRoute() {
  const response = await fetch('http://127.0.0.1:8788/api/routing/preview', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ app: 'codex', model: CONSOLIDATION_MODEL }),
    signal: AbortSignal.timeout(10000),
  });
  const preview = await response.json();
  if (!response.ok || preview.selection?.predicted?.providerId !== 'cmw809k3zbo4a'
      || preview.selection?.predicted?.model !== 'gpt-6.1-sol'
      || preview.selection?.candidates?.length !== 1) {
    throw new Error('Chatflow gpt-6.1-sol is not the sole routing candidate');
  }
}

export async function runNativeConsolidation({
  codexHome = DEFAULT_HOME, cwd = '/Users/tufu',
  config = sessionOverrides(), onStarted = () => {},
  pollMs = 5000, deadlineMs = 40 * 60 * 1000,
} = {}) {
  const launcher = '/Users/tufu/.local/share/codex-memory/bin/codex';
  const child = spawn(launcher, ['--no-daemon', 'app-server', '--stdio'], {
    cwd,
    env: {
      ...process.env, CODEX_HOME: codexHome, CODEX_MEMORY_RETRY_TOKEN: 'mixrouter-local',
      NO_PROXY: `${process.env.NO_PROXY || ''},localhost,127.0.0.1,::1`,
      no_proxy: `${process.env.no_proxy || ''},localhost,127.0.0.1,::1`,
    },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  const db = new DatabaseSync(path.join(codexHome, 'memories_1.sqlite'), { readOnly: true });
  db.exec('PRAGMA busy_timeout=5000');
  const pending = new Map();
  let id = 0;
  let exited = false;
  let rootId;
  let stderr = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', text => { stderr = (stderr + text).slice(-12000); });
  const rejectPending = error => {
    for (const item of pending.values()) item.reject(error);
    pending.clear();
  };
  child.on('error', error => { exited = true; rejectPending(error); });
  child.on('exit', (code, signal) => {
    exited = true;
    rejectPending(new Error(`App server exited: ${code}/${signal}`));
  });
  createInterface({ input: child.stdout }).on('line', line => {
    let message;
    try { message = JSON.parse(line); } catch { return; }
    const item = pending.get(message.id);
    if (!item) return;
    pending.delete(message.id);
    if (message.error) item.reject(new Error(JSON.stringify(message.error)));
    else item.resolve(message.result);
  });
  function request(method, params) {
    const requestId = ++id;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(requestId);
        reject(new Error(`Timed out waiting for ${method}`));
      }, 60000);
      pending.set(requestId, {
        resolve: value => { clearTimeout(timer); resolve(value); },
        reject: error => { clearTimeout(timer); reject(error); },
      });
      child.stdin.write(`${JSON.stringify({ id: requestId, method, params })}\n`);
    });
  }
  try {
    await request('initialize', {
      clientInfo: { name: 'codex_cli_rs', version: '0.172.0' },
      capabilities: { experimentalApi: true },
    });
    child.stdin.write(`${JSON.stringify({ method: 'initialized' })}\n`);
    const started = await request('thread/start', {
      cwd, model: config.model, modelProvider: config.model_provider,
      approvalPolicy: 'never', sandbox: 'danger-full-access', ephemeral: false, config,
    });
    rootId = started.thread.id;
    onStarted({ rootId, pid: child.pid });
    await request('turn/start', {
      threadId: rootId,
      input: [{
        type: 'text',
        text: 'Only activate this root session for built-in pending memory consolidation. Do not use tools or modify files. Reply only OK.',
      }],
    });
    const startedAt = Date.now();
    let claimed = false;
    while (Date.now() - startedAt < deadlineMs) {
      const job = db.prepare(JOB_SQL).get();
      if (job?.worker_id === rootId) {
        claimed = true;
        if (['done', 'error'].includes(job.status)) return { rootId, job };
      } else if (job?.status === 'running') {
        return { rootId, job, superseded: true };
      }
      if (exited) throw new Error('App server exited before the consolidation finished');
      if (!claimed && Date.now() - startedAt > 120000) {
        throw new Error('Native consolidation did not claim the job');
      }
      await sleep(pollMs);
    }
    throw new Error('Consolidation exceeded its 40-minute retry deadline');
  } catch (error) {
    error.rootId = rootId;
    error.stderr = stderr;
    throw error;
  } finally {
    if (!exited) {
      child.stdin.end();
      const deadline = Date.now() + 10000;
      while (!exited && Date.now() < deadline) await sleep(100);
      if (!exited) {
        child.kill('SIGTERM');
        const terminateDeadline = Date.now() + 5000;
        while (!exited && Date.now() < terminateDeadline) await sleep(100);
        if (!exited) {
          child.kill('SIGKILL');
          await new Promise(resolve => child.once('exit', resolve));
        }
      }
    }
    db.close();
  }
}

export async function tick({
  codexHome = DEFAULT_HOME, clock = nowSeconds,
  preflight = assertConsolidationRoute, runNative = runNativeConsolidation,
  log = message => console.log(JSON.stringify(message)),
} = {}) {
  const dbPath = path.join(codexHome, 'memories_1.sqlite');
  if (!existsSync(dbPath)) return { status: 'idle', attempts: 0 };
  const stateDir = path.join(codexHome, 'state', 'memory-consolidation-retry');
  const stateFile = path.join(stateDir, 'state.json');
  mkdirSync(stateDir, { recursive: true });
  const lockDir = path.join(stateDir, 'running.lock');
  const lockOwner = path.join(lockDir, 'pid');
  try {
    mkdirSync(lockDir);
  } catch (error) {
    if (error.code !== 'EEXIST') throw error;
    let stale = false;
    try {
      const pid = Number(readFileSync(lockOwner, 'utf8'));
      if (Number.isInteger(pid) && pid > 0) {
        try { process.kill(pid, 0); } catch (probeError) {
          if (probeError.code === 'ESRCH') stale = true;
        }
      }
    } catch (readError) {
      if (readError.code === 'ENOENT') stale = Date.now() - statSync(lockDir).mtimeMs > 60000;
      else throw readError;
    }
    if (!stale) return { status: 'locked' };
    rmSync(lockDir, { recursive: true });
    try { mkdirSync(lockDir); } catch (retryError) {
      if (retryError.code === 'EEXIST') return { status: 'locked' };
      throw retryError;
    }
  }
  writeFileSync(lockOwner, String(process.pid));
  const db = new DatabaseSync(dbPath);
  db.exec('PRAGMA busy_timeout=5000');
  let state = existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, 'utf8')) : {};
  const event = (name, data = {}) => {
    const entry = { at: new Date().toISOString(), event: name, ...data };
    appendFileSync(path.join(stateDir, 'events.jsonl'), `${JSON.stringify(entry)}\n`, { mode: 0o600 });
    log(entry);
  };
  function save(next) {
    if (JSON.stringify(next) === JSON.stringify(state)) return;
    writeFileSync(`${stateFile}.${process.pid}.tmp`, `${JSON.stringify(next, null, 2)}\n`, { mode: 0o600 });
    renameSync(`${stateFile}.${process.pid}.tmp`, stateFile);
    state = next;
  }
  try {
    const initialJob = db.prepare(JOB_SQL).get();
    const plan = retryPlan(initialJob, state, clock());
    if (plan.status !== 'due') {
      if (plan.status !== state.status || plan.nextRetryAt !== state.nextRetryAt) {
        event(plan.status, plan);
      }
      save(plan);
      return plan;
    }

    // Only requeue the unchanged failed row; the native lock owns all memory writes.
    const requeued = db.prepare(`
      UPDATE jobs SET status='pending',retry_at=NULL,retry_remaining=?
      WHERE kind='memory_consolidate_global' AND job_key='global'
        AND status=? AND worker_id IS ? AND ownership_token IS ?
        AND input_watermark IS ? AND finished_at IS ? AND last_error IS ?
        AND (lease_until IS NULL OR lease_until<=?)
    `).run(
      RETRY_DELAYS_SECONDS.length - plan.attempts,
      initialJob.status, initialJob.worker_id, initialJob.ownership_token,
      initialJob.input_watermark, initialJob.finished_at, initialJob.last_error, clock(),
    );
    if (requeued.changes !== 1) return { ...plan, status: 'changed' };
    save({ ...plan, status: 'running', attempts: plan.attempts + 1, lastAttemptStartedAt: clock() });
    event('retry_started', { attempt: state.attempts, cycle: state.cycle });
    let rootId;
    try {
      await preflight();
      const queued = db.prepare(JOB_SQL).get();
      if (queued.status !== 'pending' || queued.ownership_token !== initialJob.ownership_token
          || queued.input_watermark !== initialJob.input_watermark) {
        event('job_changed_before_start', { status: queued.status, workerId: queued.worker_id });
        save(retryPlan(queued, state, clock()));
        return state;
      }
      const result = await runNative({
        codexHome,
        onStarted: info => {
          rootId = info.rootId;
          save({ ...state, ...info });
          event('native_started', info);
        },
      });
      rootId = result.rootId;
      if (result.superseded) {
        event('native_owned_by_another_session', { workerId: result.job.worker_id });
        return state;
      }
      if (result.job.status !== 'done') throw new Error(`Native consolidation failed: ${result.job.last_error}`);
      event('retry_succeeded', {
        attempt: state.attempts, rootId, inputWatermark: result.job.input_watermark,
        successWatermark: result.job.last_success_watermark,
      });
      save({ status: 'done', attempts: 0, lastSuccessfulRootId: rootId });
      return state;
    } catch (error) {
      rootId ??= error.rootId;
      // The app server is stopped before recovering a row left by a crashed attempt.
      db.prepare(`
        UPDATE jobs SET status='error',finished_at=?,lease_until=NULL,
          retry_at=NULL,retry_remaining=max(retry_remaining-1,0),last_error='retry_worker_failed'
        WHERE kind='memory_consolidate_global' AND job_key='global'
          AND ((status='running' AND worker_id=?)
            OR (status='pending' AND ownership_token IS ? AND worker_id IS ?))
      `).run(clock(), rootId ?? '', initialJob.ownership_token, initialJob.worker_id);
      event('retry_failed', { attempt: state.attempts, rootId, error: error.message });
      const latest = db.prepare(JOB_SQL).get();
      save(retryPlan(latest, { ...state, lastAttemptFinishedAt: clock() }, clock()));
      return state;
    }
  } finally {
    db.close();
    rmSync(lockDir, { recursive: true, force: true });
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const state = await tick();
    if (['waiting', 'due', 'running', 'changed', 'locked'].includes(state.status)) process.exitCode = 10;
  } catch (error) {
    console.error(JSON.stringify({ event: 'retry_supervisor_error', error: error.message }));
    process.exitCode = 1;
  }
}
