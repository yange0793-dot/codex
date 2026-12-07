import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { DEFAULT_HOME, JOB_SQL, assertRoute, runPipeline, sessionConfig } from './native.mjs';

export const RETRY_DELAYS_SECONDS = [60, 300, 900];
const nowSeconds = () => Math.floor(Date.now() / 1000);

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

export function sessionOverrides() {
  return sessionConfig({ extraction: false });
}

export const assertConsolidationRoute = assertRoute;

export function runNativeConsolidation(options = {}) {
  return runPipeline({ ...options, config: options.config ?? sessionOverrides() });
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
        onEvent: entry => event('native_event', { detail: entry }),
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
        successWatermark: result.job.last_success_watermark, receiptPath: result.receiptPath,
      });
      save({ status: 'done', attempts: 0, lastSuccessfulRootId: rootId,
        receiptPath: result.receiptPath });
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
      event('retry_failed', { attempt: state.attempts, rootId, error: error.message,
        receiptPath: error.result?.receiptPath, lifecycle: error.result?.lifecycle });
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
