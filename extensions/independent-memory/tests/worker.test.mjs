import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { eligibleThreads, tick } from '../runtime/worker.mjs';
import { MODEL, sessionConfig } from '../runtime/native.mjs';
import { needsInjection, readMemory, summaryPreview } from '../marketplace/plugins/independent-memory/scripts/read-memory.mjs';

function fixture(t) {
  const home = mkdtempSync(path.join(os.tmpdir(), 'independent-memory-test-'));
  const state = new DatabaseSync(path.join(home, 'state_5.sqlite'));
  const memory = new DatabaseSync(path.join(home, 'memories_1.sqlite'));
  state.exec(`CREATE TABLE threads (
    id TEXT,source TEXT,memory_mode TEXT,archived INTEGER,updated_at_ms INTEGER
  )`);
  memory.exec(`CREATE TABLE jobs (
    kind TEXT,job_key TEXT,status TEXT,worker_id TEXT,ownership_token TEXT,
    started_at INTEGER,finished_at INTEGER,lease_until INTEGER,retry_at INTEGER,
    retry_remaining INTEGER,last_error TEXT,input_watermark INTEGER,last_success_watermark INTEGER,
    PRIMARY KEY(kind,job_key)
  );
  CREATE TABLE stage1_outputs (thread_id TEXT,source_updated_at INTEGER);
  INSERT INTO jobs VALUES ('memory_consolidate_global','global','done','previous','token',
    99990,99999,NULL,NULL,3,NULL,90,90)`);
  const add = (id, changes = {}) => {
    const row = { id, source: 'cli', mode: 'enabled', archived: 0, updated: 70000, ...changes };
    state.prepare('INSERT INTO threads VALUES (?,?,?,?,?)')
      .run(row.id, row.source, row.mode, row.archived, row.updated * 1000);
  };
  t.after(() => { state.close(); memory.close(); rmSync(home, { recursive: true, force: true }); });
  return { home, state, memory, add };
}

test('eligibility preserves successful watermarks, idle limits, leases and retry budgets', t => {
  const f = fixture(t);
  for (const id of ['new', 'saved', 'noop', 'leased', 'waiting', 'exhausted', 'changed']) f.add(id);
  f.add('active', { updated: 99000 });
  f.add('disabled', { mode: 'disabled' });
  f.add('archived', { archived: 1 });
  f.add('worker', { source: 'exec' });
  f.memory.exec("INSERT INTO stage1_outputs VALUES ('saved',70000)");
  const insert = f.memory.prepare("INSERT INTO jobs VALUES ('memory_stage1',?,?,NULL,NULL,NULL,NULL,?,?,?,NULL,?,?)");
  insert.run('noop', 'done', null, null, 3, 70000, 70000);
  insert.run('leased', 'running', 100100, null, 3, 70000, null);
  insert.run('waiting', 'error', null, 100100, 3, 70000, null);
  insert.run('exhausted', 'error', null, null, 0, 70000, null);
  insert.run('changed', 'error', null, 100100, 0, 60000, null);
  assert.deepEqual(eligibleThreads(f.state, f.memory, 100000).map(r => r.id), ['new', 'changed']);
});

test('normal runs leave main-thread enrollment separate and pin both memory models', () => {
  const config = sessionConfig();
  assert.equal(config.model, MODEL);
  assert.equal(config['memories.extract_model'], MODEL);
  assert.equal(config['memories.consolidation_model'], MODEL);
  assert.equal(config['memories.generate_memories'], false);
  assert.equal(config['features.memories'], true);
  assert.equal(config['features.hooks'], false);
  assert.equal(config['features.plugins'], false);
});

test('no eligible work performs no provider or model request', async t => {
  const f = fixture(t);
  assert.equal((await tick({
    codexHome: f.home, clock: () => 100000,
    preflight: () => assert.fail('no preflight needed'),
    run: () => assert.fail('no model request needed'),
  })).status, 'idle');
});

test('completed consolidation is revisited after its cooldown to include memory notes', async t => {
  const f = fixture(t);
  f.memory.exec('UPDATE jobs SET finished_at=70000');
  let calls = 0;
  const result = await tick({
    codexHome: f.home, clock: () => 100000, preflight: async () => {},
    run: async ({ config }) => {
      calls++;
      assert.equal(config['memories.max_rollout_age_days'], 0);
      return { passed: true, rootId: 'notes-maintenance' };
    },
  });
  assert.equal(calls, 1);
  assert.equal(result.status, 'done');
});

test('a concurrent invocation cannot create another worker', async t => {
  const f = fixture(t);
  f.add('ready');
  let release;
  let started;
  const running = new Promise(resolve => { started = resolve; });
  const options = {
    codexHome: f.home, clock: () => 100000, preflight: async () => {},
    run: async ({ onStarted }) => {
      onStarted({ rootId: 'ours', pid: process.pid });
      started();
      await new Promise(resolve => { release = resolve; });
      return { passed: true, rootId: 'ours' };
    },
  };
  const first = tick(options);
  await running;
  assert.equal((await tick(options)).status, 'locked');
  release();
  assert.equal((await first).status, 'done');
});

test('provider preflight cannot reset the live consolidation job on failure', async t => {
  const f = fixture(t);
  const before = f.memory.prepare('SELECT * FROM jobs').get();
  await assert.rejects(tick({
    codexHome: f.home, consolidateNow: true, clock: () => 100000,
    preflight: async () => { throw new Error('route changed'); },
    run: () => assert.fail('must not run'),
  }), /route changed/);
  assert.deepEqual(f.memory.prepare('SELECT * FROM jobs').get(), before);
});

test('live native leases prevent overlapping pipelines', async t => {
  const f = fixture(t);
  f.add('ready');
  f.memory.exec("UPDATE jobs SET status='running',lease_until=100100");
  assert.equal((await tick({
    codexHome: f.home, clock: () => 100000, force: true,
    preflight: () => assert.fail('another worker owns the database'),
  })).status, 'running');
});

test('startup memory retains guidance, references and Unicode-safe bounded summary', t => {
  const f = fixture(t);
  mkdirSync(path.join(f.home, 'memories'));
  const summary = `v1\nSTART${'\u4e2d'.repeat(10000)}END`;
  writeFileSync(path.join(f.home, 'memories/memory_summary.md'), summary);
  const rendered = readMemory(f.home);
  assert.ok(rendered.includes(path.join(f.home, 'memories/MEMORY.md')));
  assert.ok(rendered.includes('<oai-mem-citation>'));
  assert.ok(rendered.includes('START'));
  assert.ok(rendered.includes('END'));
  assert.ok(!rendered.includes('\uFFFD'));
  assert.ok(!rendered.includes('{{'));
  assert.ok(Buffer.byteLength(summaryPreview(summary)) < 10200);
});

test('resume reuses unchanged context and restores it after compaction', async t => {
  const f = fixture(t);
  const transcript = path.join(f.home, 'session.jsonl');
  const message = {
    type: 'response_item', payload: { type: 'message', role: 'developer',
      content: [{ type: 'input_text', text: 'memory context' }] },
  };
  writeFileSync(transcript, JSON.stringify(message) + '\n');
  const input = { source: 'resume', transcript_path: transcript };
  assert.equal(await needsInjection(input, 'memory context'), false);
  assert.equal(await needsInjection(input, 'updated context'), true);
  assert.equal(await needsInjection({ ...input, source: 'compact' }, 'memory context'), true);
  writeFileSync(transcript, `${JSON.stringify(message)}\n${JSON.stringify({ type: 'compacted' })}\n`);
  assert.equal(await needsInjection(input, 'memory context'), true);
});
