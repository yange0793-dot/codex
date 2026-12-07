import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import {
  RETRY_DELAYS_SECONDS, retryPlan, sessionOverrides, tick,
} from '../runtime/retry.mjs';
import { PROVIDER } from '../runtime/native.mjs';

function fixture(t, overrides = {}) {
  const root = mkdtempSync(path.join(os.tmpdir(), 'codex-memory-retry-test-'));
  const db = new DatabaseSync(path.join(root, 'memories_1.sqlite'));
  db.exec(`
    CREATE TABLE jobs (
      kind TEXT,job_key TEXT,status TEXT,worker_id TEXT,ownership_token TEXT,
      started_at INTEGER,finished_at INTEGER,lease_until INTEGER,retry_at INTEGER,
      retry_remaining INTEGER,last_error TEXT,input_watermark INTEGER,last_success_watermark INTEGER,
      PRIMARY KEY(kind,job_key)
    );
    INSERT INTO jobs VALUES (
      'memory_consolidate_global','global','error','original','original-token',
      990,1000,NULL,4600,0,'failed_agent',20,10
    );
  `);
  for (const [key, value] of Object.entries(overrides)) {
    db.prepare(`UPDATE jobs SET ${key}=?`).run(value);
  }
  t.after(() => { db.close(); rmSync(root, { recursive: true, force: true }); });
  const getJob = () => db.prepare('SELECT * FROM jobs').get();
  const getState = () => JSON.parse(readFileSync(
    path.join(root, 'state/memory-consolidation-retry/state.json'), 'utf8',
  ));
  let now = 1000;
  const events = [];
  const options = {
    codexHome: root, clock: () => now, preflight: async () => {},
    log: event => events.push(event),
  };
  return { root, db, getJob, getState, events, options, setTime: value => { now = value; } };
}

test('three persisted retries follow 1, 5, 15 minutes and stop after exhaustion', async t => {
  assert.deepEqual(RETRY_DELAYS_SECONDS, [60, 300, 900]);
  const f = fixture(t);
  const budgets = [];
  let calls = 0;
  f.options.runNative = async ({ onStarted }) => {
    budgets.push(f.getJob().retry_remaining);
    const rootId = `retry-${++calls}`;
    onStarted({ rootId, pid: process.pid });
    f.db.prepare(`
      UPDATE jobs SET status='error',worker_id=?,ownership_token=?,finished_at=?,
        retry_at=?,retry_remaining=retry_remaining-1,last_error='failed_agent'
    `).run(rootId, rootId, f.options.clock(), f.options.clock() + 3600);
    return { rootId, job: f.getJob() };
  };
  f.setTime(1059);
  assert.equal((await tick(f.options)).status, 'waiting');
  assert.equal(calls, 0);
  f.setTime(1060);
  assert.equal((await tick(f.options)).nextRetryAt, 1360);
  assert.equal(f.getState().attempts, 1);
  f.setTime(1359);
  await tick(f.options);
  assert.equal(calls, 1);
  f.setTime(1360);
  assert.equal((await tick(f.options)).nextRetryAt, 2260);
  assert.equal(f.getState().attempts, 2);
  f.setTime(2259);
  await tick(f.options);
  assert.equal(calls, 2);
  f.setTime(2260);
  assert.equal((await tick(f.options)).status, 'exhausted');
  f.setTime(20000);
  assert.equal((await tick(f.options)).status, 'exhausted');
  assert.equal(calls, 3);
  assert.deepEqual(budgets, [3, 2, 1]);
  assert.equal(f.getJob().retry_remaining, 0);
  assert.equal(f.getJob().input_watermark, 20);
  assert.equal(f.getJob().last_success_watermark, 10);
});

test('success stops retries and does not start another native task', async t => {
  const f = fixture(t);
  let calls = 0;
  f.options.runNative = async ({ onStarted }) => {
    calls++;
    onStarted({ rootId: 'success', pid: process.pid });
    f.db.exec(`
      UPDATE jobs SET status='done',worker_id='success',ownership_token='success-token',
        finished_at=1060,last_error=NULL,last_success_watermark=input_watermark
    `);
    return { rootId: 'success', job: f.getJob() };
  };
  f.setTime(1060);
  assert.equal((await tick(f.options)).status, 'done');
  f.setTime(20000);
  assert.equal((await tick(f.options)).status, 'done');
  assert.equal(calls, 1);
  assert.equal(f.getState().attempts, 0);
});

test('a new input batch gets a new bounded retry budget', () => {
  const job = { status: 'error', input_watermark: 21, last_success_watermark: 10,
    finished_at: 2000, last_error: 'failed_agent' };
  const exhausted = { cycle: '20:10', attempts: 3, status: 'exhausted' };
  const next = retryPlan(job, exhausted, 2059);
  assert.equal(next.attempts, 0);
  assert.equal(next.status, 'waiting');
  assert.equal(next.nextRetryAt, 2060);
  assert.equal(retryPlan(job, next, 2060).status, 'due');
});

test('a running native job is left untouched', async t => {
  const f = fixture(t, { status: 'running', lease_until: 6000 });
  f.options.preflight = async () => assert.fail('must not preflight a running job');
  f.options.runNative = async () => assert.fail('must not launch a duplicate');
  f.setTime(3000);
  const before = f.getJob();
  assert.equal((await tick(f.options)).status, 'running');
  assert.deepEqual(f.getJob(), before);
});

test('concurrent timer invocations cannot launch duplicate recovery workers', async t => {
  const f = fixture(t);
  let release;
  let started;
  const active = new Promise(resolve => { started = resolve; });
  f.options.runNative = async ({ onStarted }) => {
    onStarted({ rootId: 'only-worker', pid: process.pid });
    started();
    await new Promise(resolve => { release = resolve; });
    f.db.exec("UPDATE jobs SET status='done',worker_id='only-worker',last_error=NULL,last_success_watermark=20");
    return { rootId: 'only-worker', job: f.getJob() };
  };
  f.setTime(1060);
  const first = tick(f.options);
  await active;
  assert.equal((await tick(f.options)).status, 'locked');
  release();
  assert.equal((await first).status, 'done');
  assert.equal(f.events.filter(event => event.event === 'retry_started').length, 1);
});

test('preflight failure consumes one retry and restores a retryable failed job', async t => {
  const f = fixture(t);
  f.setTime(1060);
  f.options.preflight = async () => { throw new Error('Chatflow unavailable'); };
  f.options.runNative = async () => assert.fail('must not use another provider');
  const state = await tick(f.options);
  assert.equal(state.attempts, 1);
  assert.equal(state.status, 'waiting');
  assert.equal(state.nextRetryAt, 1360);
  assert.equal(f.getJob().status, 'error');
  assert.equal(f.getJob().last_error, 'retry_worker_failed');
  assert.equal(f.getJob().retry_remaining, 2);
  assert.equal(f.getJob().last_success_watermark, 10);
});

test('a competing native claim during preflight is never overwritten', async t => {
  const f = fixture(t);
  f.setTime(1060);
  f.options.preflight = async () => f.db.exec(`
    UPDATE jobs SET status='running',worker_id='peer',ownership_token='peer-token',lease_until=5000
  `);
  f.options.runNative = async () => assert.fail('the peer already owns consolidation');
  await tick(f.options);
  assert.equal(f.getJob().status, 'running');
  assert.equal(f.getJob().worker_id, 'peer');
  assert.equal(f.getJob().ownership_token, 'peer-token');
});

test('worker startup failure cannot mark an unrelated running job failed', async t => {
  const f = fixture(t);
  f.setTime(1060);
  f.options.runNative = async ({ onStarted }) => {
    onStarted({ rootId: 'ours', pid: process.pid });
    f.db.exec(`
      UPDATE jobs SET status='running',worker_id='peer',ownership_token='peer-token',lease_until=5000
    `);
    throw new Error('our worker exited');
  };
  await tick(f.options);
  assert.equal(f.getJob().status, 'running');
  assert.equal(f.getJob().worker_id, 'peer');
});

test('retry session pins Chatflow Sol and excludes extraction candidates', () => {
  const config = sessionOverrides();
  assert.equal(config.model, 'chatflow/gpt-6.1-sol');
  assert.equal(config['memories.consolidation_model'], 'chatflow/gpt-6.1-sol');
  assert.equal(config['memories.extract_model'], 'chatflow/gpt-6.1-sol');
  assert.equal(config['memories.max_rollout_age_days'], 0);
  assert.equal(config['memories.min_rollout_idle_hours'], 48);
  assert.equal(config['memories.generate_memories'], false);
  assert.equal(config.model_provider, PROVIDER);
  assert.equal(config['memories.model_provider'], PROVIDER);
  assert.equal(config['features.hooks'], false);
  assert.equal(config['features.plugins'], false);
});
