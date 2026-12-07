import assert from 'node:assert/strict';
import { chmodSync, copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { runNativeConsolidation, sessionOverrides } from '../runtime/retry.mjs';

function fixture(t) {
  const codexHome = mkdtempSync(path.join(os.tmpdir(), 'memory-native-'));
  const binary = path.join(codexHome, 'native.mjs');
  copyFileSync(new URL('./fixtures/native.mjs', import.meta.url), binary);
  chmodSync(binary, 0o700);
  writeFileSync(path.join(codexHome, 'config.toml'), '[mcp_servers.slow]\nenabled=true\n');
  const db = new DatabaseSync(path.join(codexHome, 'memories_1.sqlite'));
  db.exec(`CREATE TABLE jobs (
    kind TEXT,job_key TEXT,status TEXT,worker_id TEXT,started_at INTEGER,
    finished_at INTEGER,last_error TEXT,input_watermark INTEGER,last_success_watermark INTEGER
  );
  INSERT INTO jobs VALUES ('memory_consolidate_global','global','pending',NULL,1,NULL,NULL,20,10)`);
  db.close();
  t.after(() => rmSync(codexHome, { recursive: true, force: true }));
  return { codexHome, binary, pollMs: 10, deadlineMs: 2000 };
}

test('retry config is applied before app-server initialization and records internal completion', async t => {
  const result = await runNativeConsolidation(fixture(t));
  assert.equal(result.consolidated, true);
  assert.equal(result.passed, true);
  assert.ok(result.lifecycle.some(row =>
    row.threadId === 'fixture-agent' && row.event === 'turn/completed' && row.status === 'completed'));
});

test('internal consolidation errors survive in the failed run receipt', async t => {
  const options = fixture(t);
  await assert.rejects(runNativeConsolidation({
    ...options, config: { ...sessionOverrides(), 'fixture.fail': true },
  }), error => {
    assert.match(error.message, /failed_agent/);
    assert.equal(error.result.passed, false);
    assert.equal(error.result.job.last_success_watermark, 10);
    const receipt = JSON.parse(readFileSync(error.result.receiptPath, 'utf8'));
    assert.ok(receipt.lifecycle.some(row =>
      row.event === 'error' && row.error.message === 'fixture upstream stream failed'));
    return true;
  });
});
