import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { DEFAULT_HOME, JOB_SQL, assertRoute, runPipeline, sessionConfig } from './native.mjs';

export function eligibleThreads(state, memories, now) {
  const rows = state.prepare(`
    SELECT id,updated_at_ms/1000 AS watermark FROM threads
    WHERE source IN ('cli','vscode','atlas','chatgpt')
      AND memory_mode='enabled' AND archived=0
      AND updated_at_ms BETWEEN ? AND ?
    ORDER BY updated_at_ms DESC LIMIT 5000
  `).all((now - 10 * 86400) * 1000, (now - 6 * 3600) * 1000);
  const output = memories.prepare('SELECT source_updated_at FROM stage1_outputs WHERE thread_id=?');
  const jobQuery = memories.prepare("SELECT * FROM jobs WHERE kind='memory_stage1' AND job_key=?");
  return rows.filter(row => {
    const job = jobQuery.get(row.id);
    if (output.get(row.id)?.source_updated_at >= row.watermark
        || job?.last_success_watermark >= row.watermark
        || (job?.status === 'running' && job.lease_until > now)) return false;
    return !job || row.watermark > job.input_watermark
      || (job.retry_remaining > 0 && (!job.retry_at || job.retry_at <= now));
  });
}

export async function tick({
  codexHome = DEFAULT_HOME, force = false, consolidateNow = false, maxRollouts = 2,
  run = runPipeline, preflight = assertRoute, retry,
  clock = () => Math.floor(Date.now() / 1000),
} = {}) {
  const root = path.join(codexHome, 'state', 'independent-memory');
  mkdirSync(root, { recursive: true });
  const lock = path.join(root, 'worker.lock');
  const owner = path.join(lock, 'pid');
  try { mkdirSync(lock); } catch (error) {
    if (error.code !== 'EEXIST') throw error;
    let stale = false;
    try {
      const pid = Number(readFileSync(owner, 'utf8'));
      if (Number.isInteger(pid) && pid > 0) {
        try { process.kill(pid, 0); } catch (probe) { stale = probe.code === 'ESRCH'; }
      }
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
      stale = Date.now() - statSync(lock).mtimeMs > 60000;
    }
    if (!stale) return { status: 'locked' };
    rmSync(lock, { recursive: true });
    try { mkdirSync(lock); } catch (error) {
      if (error.code === 'EEXIST') return { status: 'locked' };
      throw error;
    }
  }
  writeFileSync(owner, String(process.pid));
  const memories = new DatabaseSync(path.join(codexHome, 'memories_1.sqlite'));
  const threads = new DatabaseSync(path.join(codexHome, 'state_5.sqlite'), { readOnly: true });
  memories.exec('PRAGMA busy_timeout=5000');
  threads.exec('PRAGMA busy_timeout=5000');
  const file = path.join(root, 'worker.json');
  const previous = existsSync(file) ? JSON.parse(readFileSync(file, 'utf8')) : {};
  const event = data => appendFileSync(path.join(root, 'events.jsonl'),
    `${JSON.stringify({ at: new Date().toISOString(), ...data })}\n`, { mode: 0o600 });
  const save = data => {
    writeFileSync(`${file}.tmp`, `${JSON.stringify(data, null, 2)}\n`, { mode: 0o600 });
    renameSync(`${file}.tmp`, file);
  };
  try {
    const now = clock();
    if (memories.prepare("SELECT 1 FROM jobs WHERE status='running' AND lease_until>? LIMIT 1").get(now)) {
      return { status: 'running' };
    }
    let global = memories.prepare(JOB_SQL).get();
    if (global?.last_error && ['error', 'pending'].includes(global.status)) {
      const retryTick = retry || (await import('./retry.mjs')).tick;
      const result = await retryTick({ codexHome });
      if (result.status !== 'done') return result;
      global = memories.prepare(JOB_SQL).get();
    }
    if (!force && previous.nextScanAt > now) return { status: 'idle' };
    const candidates = eligibleThreads(threads, memories, now);
    const needsConsolidation = !global || (['done', 'pending'].includes(global.status)
      && (!global.finished_at || global.finished_at <= now - 6 * 3600));
    if (!candidates.length && !needsConsolidation && !consolidateNow) return { status: 'idle' };
    await preflight();
    if (consolidateNow && global) {
      // Clear only this idle job's cooldown. Native code still owns work and watermarks.
      const changed = memories.prepare(`
        UPDATE jobs SET status='pending',finished_at=NULL,retry_at=NULL
        WHERE kind='memory_consolidate_global' AND job_key='global'
          AND status=? AND worker_id IS ? AND finished_at IS ? AND input_watermark IS ?
          AND (lease_until IS NULL OR lease_until<=?)
      `).run(global.status, global.worker_id, global.finished_at, global.input_watermark, now);
      if (changed.changes !== 1) return { status: 'changed' };
    }
    save({ status: 'running', lastStartedAt: now, nextScanAt: now + 300 });
    event({ event: 'pipeline_started', eligible: candidates.length });
    const result = await run({
      codexHome, config: sessionConfig({ extraction: candidates.length > 0, maxRollouts }),
      onStarted: info => { save({ status: 'running', ...info, lastStartedAt: now }); event({ event: 'native_started', ...info }); },
      onEvent: event,
    });
    const resultState = {
      status: result.passed ? 'done' : 'changed', rootId: result.rootId,
      receiptPath: result.receiptPath, nextScanAt: clock() + 300,
    };
    save(resultState);
    event({ event: 'pipeline_finished', ...resultState });
    return resultState;
  } catch (error) {
    save({ status: 'error', error: error.message, nextScanAt: clock() + 300 });
    event({ event: 'pipeline_failed', error: error.message });
    throw error;
  } finally {
    threads.close();
    memories.close();
    rmSync(lock, { recursive: true, force: true });
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const result = await tick({
      force: process.argv.includes('--once'),
      consolidateNow: process.argv.includes('--consolidate-now'),
      maxRollouts: process.argv.includes('--one-rollout') ? 1 : 2,
    });
    if (!['idle', 'locked', 'running'].includes(result.status)) console.log(JSON.stringify(result));
    if (['waiting', 'due', 'running', 'changed', 'locked', 'exhausted'].includes(result.status)) process.exitCode = 10;
  } catch (error) {
    console.error(JSON.stringify({ event: 'independent_memory_failed', error: error.message }));
    process.exitCode = 1;
  }
}
