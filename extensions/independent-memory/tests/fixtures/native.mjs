#!/usr/bin/env node
import assert from 'node:assert/strict';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import path from 'node:path';

const config = {};
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i] !== '-c') continue;
  const entry = process.argv[++i];
  const split = entry.indexOf('=');
  config[entry.slice(0, split)] = JSON.parse(entry.slice(split + 1));
}
const send = message => process.stdout.write(`${JSON.stringify(message)}\n`);
const notify = (method, params) => send({ method, params });
const db = new DatabaseSync(path.join(process.env.CODEX_HOME, 'memories_1.sqlite'));
const input = createInterface({ input: process.stdin });
input.on('close', () => db.close());
input.on('line', line => {
  const { id, method } = JSON.parse(line);
  if (id === undefined) return;
  try {
    if (method === 'initialize') {
      assert.equal(config['mcp_servers.slow.enabled'], false);
      assert.equal(config['features.plugins'], false);
      assert.equal(config['features.hooks'], false);
      assert.equal(config['memories.max_rollout_age_days'], 0);
      send({ id, result: {} });
    } else if (method === 'thread/start') {
      send({ id, result: { thread: { id: 'fixture-root' } } });
      notify('thread/started', { thread: { id: 'fixture-agent', source: 'memoryConsolidation' } });
    } else if (method === 'turn/start') {
      send({ id, result: { turn: { id: 'fixture-turn', status: 'inProgress' } } });
      notify('turn/completed', { threadId: 'fixture-root', turn: { id: 'root-turn', status: 'completed' } });
      const failed = config['fixture.fail'] === true;
      const error = failed ? { message: 'fixture upstream stream failed' } : null;
      if (failed) notify('error', { threadId: 'fixture-agent', error, willRetry: false });
      notify('turn/completed', {
        threadId: 'fixture-agent',
        turn: { id: 'agent-turn', status: failed ? 'failed' : 'completed', error },
      });
      db.prepare(`UPDATE jobs SET worker_id='fixture-root',status=?,last_error=?,
        last_success_watermark=CASE WHEN ? THEN last_success_watermark ELSE input_watermark END`)
        .run(failed ? 'error' : 'done', failed ? 'failed_agent' : null, Number(failed));
    }
  } catch (error) {
    send({ id, error: { code: -32602, message: error.message } });
  }
});
