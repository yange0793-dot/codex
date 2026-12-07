import { spawn, execFileSync } from 'node:child_process';
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';

export const DEFAULT_HOME = '/Users/tufu/.codex';
export const BINARY = '/Users/tufu/.local/share/codex-memory/bin/codex';
export const MODEL = 'chatflow/gpt-6.1-sol';
export const PROVIDER = 'codex-memory-casa';
export const JOB_SQL = "SELECT * FROM jobs WHERE kind='memory_consolidate_global' AND job_key='global'";

export function lifecycleEvent(message) {
  const { method, params = {} } = message;
  if (method === 'thread/started') return {
    event: method, threadId: params.thread?.id, source: params.thread?.source,
    status: params.thread?.status,
  };
  if (method === 'turn/started' || method === 'turn/completed') return {
    event: method, threadId: params.threadId, turnId: params.turn?.id,
    status: params.turn?.status, error: params.turn?.error,
  };
  if (method === 'thread/status/changed') return {
    event: method, threadId: params.threadId, status: params.status,
  };
  if (method === 'error') return { event: method, ...params };
  if (method === 'thread/closed') return { event: method, threadId: params.threadId };
  return null;
}

export function sessionConfig({ extraction = true, maxRollouts = 2 } = {}) {
  return {
    model_provider: PROVIDER,
    model: MODEL,
    'memories.model_provider': PROVIDER,
    'memories.extract_model': MODEL,
    'memories.consolidation_model': MODEL,
    'memories.version': 'v1',
    'memories.dual_write': false,
    'memories.generate_memories': false,
    'memories.use_memories': false,
    'memories.max_rollout_age_days': extraction ? 10 : 0,
    'memories.min_rollout_idle_hours': extraction ? 6 : 48,
    'memories.max_rollouts_per_startup': maxRollouts,
    'features.memories': true,
    'features.plugins': false,
    'features.hooks': false,
    'features.apps': false,
    'features.multi_agent': false,
  };
}

export async function assertRoute() {
  const response = await fetch('http://127.0.0.1:8788/api/routing/preview', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ app: 'codex', model: MODEL }),
    signal: AbortSignal.timeout(10000),
  });
  const preview = await response.json();
  if (!response.ok || preview.selection?.predicted?.providerId !== 'cmw809k3zbo4a'
      || preview.selection?.predicted?.model !== 'gpt-6.1-sol'
      || preview.selection?.candidates?.length !== 1) {
    throw new Error('Chatflow gpt-6.1-sol must be the sole memory routing candidate');
  }
}

function disabledMcpServers(codexHome) {
  const names = JSON.parse(execFileSync('python3', ['-c',
    'import json,sys,tomllib; print(json.dumps(list(tomllib.load(open(sys.argv[1],"rb")).get("mcp_servers",{}))))',
    path.join(codexHome, 'config.toml')], { encoding: 'utf8' }));
  return Object.fromEntries(names.map(name => [`mcp_servers.${name}.enabled`, false]));
}

export async function runPipeline({
  codexHome = DEFAULT_HOME, binary = BINARY, cwd = '/Users/tufu',
  config = sessionConfig(), onStarted = () => {}, onEvent = () => {},
  pollMs = 1000, deadlineMs = 40 * 60 * 1000, disableMcp = true,
} = {}) {
  const state = path.join(codexHome, 'state', 'independent-memory');
  mkdirSync(state, { recursive: true });
  const startedAt = new Date().toISOString();
  const stamp = startedAt.replaceAll(':', '-');
  const logPath = path.join(state, `native-${stamp}.log`);
  const receiptPath = path.join(state, `run-${stamp}.json`);
  const lifecyclePath = path.join(state, `lifecycle-${stamp}.jsonl`);
  const lifecycle = [];
  const record = data => {
    const entry = { at: new Date().toISOString(), ...data };
    lifecycle.push(entry);
    appendFileSync(lifecyclePath, `${JSON.stringify(entry)}\n`, { mode: 0o600 });
    onEvent(entry);
  };
  const overrides = { ...config, ...(disableMcp ? disabledMcpServers(codexHome) : {}) };
  const args = ['--no-daemon'];
  for (const [key, value] of Object.entries(overrides)) {
    args.push('-c', `${key}=${JSON.stringify(value)}`);
  }
  args.push('app-server', '--stdio');
  const child = spawn(binary, args, {
    cwd, env: {
      ...process.env, CODEX_HOME: codexHome,
      NO_PROXY: `${process.env.NO_PROXY || ''},localhost,127.0.0.1,::1`,
      no_proxy: `${process.env.no_proxy || ''},localhost,127.0.0.1,::1`,
      RUST_LOG: 'warn,codex_memories_write=debug,codex_http_client=debug',
    },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  const db = new DatabaseSync(path.join(codexHome, 'memories_1.sqlite'), { readOnly: true });
  db.exec('PRAGMA busy_timeout=5000');
  let rootId;
  let rootTurn;
  let exited = false;
  let lastSettled;
  let stderr = '';
  let nextId = 0;
  const pending = new Map();
  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
  const exitPromise = new Promise(resolve => child.once('exit', resolve));
  const rejectPending = error => {
    for (const item of pending.values()) item.reject(error);
    pending.clear();
  };
  child.on('error', error => { exited = true; rejectPending(error); });
  child.on('exit', (code, signal) => {
    exited = true;
    record({ event: 'process_exit', code, signal });
    rejectPending(new Error(`Memory app-server exited ${code}/${signal}`));
  });
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', text => {
    stderr = (stderr + text).slice(-16000);
    appendFileSync(logPath, text, { mode: 0o600 });
  });
  createInterface({ input: child.stdout }).on('line', line => {
    let message;
    try { message = JSON.parse(line); } catch { return; }
    const notification = lifecycleEvent(message);
    if (notification) record(notification);
    const item = message.method ? undefined : pending.get(message.id);
    if (item) {
      pending.delete(message.id);
      if (message.error) item.reject(new Error(JSON.stringify(message.error)));
      else item.resolve(message.result);
    } else if (message.method === 'turn/completed' && message.params.threadId === rootId) {
      rootTurn = message.params.turn;
      onEvent({ event: 'root_turn_completed', status: rootTurn.status, error: rootTurn.error });
    }
  });
  function request(method, params) {
    const id = ++nextId;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`Timed out waiting for ${method}`));
      }, 60000);
      pending.set(id, {
        resolve: result => { clearTimeout(timer); resolve(result); },
        reject: error => { clearTimeout(timer); reject(error); },
      });
      child.stdin.write(`${JSON.stringify({ id, method, params })}\n`);
    });
  }
  const extractionJobs = () => rootId ? db.prepare(
    "SELECT job_key,status,started_at,finished_at,last_error,input_watermark,last_success_watermark FROM jobs WHERE kind='memory_stage1' AND worker_id=?",
  ).all(rootId) : [];
  const save = result => {
    result.lifecyclePath = lifecyclePath;
    result.lifecycle = [...lifecycle];
    writeFileSync(receiptPath, `${JSON.stringify(result, null, 2)}\n`, { mode: 0o600 });
    return result;
  };
  try {
    await request('initialize', {
      clientInfo: { name: 'codex_cli_rs', version: '0.172.0' },
      capabilities: { experimentalApi: true },
    });
    child.stdin.write(`${JSON.stringify({ method: 'initialized' })}\n`);
    const started = await request('thread/start', {
      cwd, model: config.model, modelProvider: config.model_provider,
      approvalPolicy: 'never', sandbox: 'danger-full-access', ephemeral: false,
      config: overrides,
    });
    rootId = started.thread.id;
    onStarted({ rootId, pid: child.pid, logPath, receiptPath });
    await request('turn/start', {
      threadId: rootId,
      input: [{ type: 'text', text: 'Reply only OK. Do not use tools. Built-in background memory maintenance runs separately.' }],
    });
    const deadline = Date.now() + deadlineMs;
    let previous = '';
    while (Date.now() < deadline) {
      if (exited) throw new Error('Memory app-server exited before maintenance finished');
      const job = db.prepare(JOB_SQL).get();
      const extraction = extractionJobs();
      const ownedGlobal = job?.worker_id === rootId;
      const active = extraction.some(row => row.status === 'running')
        || (ownedGlobal && job.status === 'running');
      const marker = JSON.stringify({ extraction: extraction.map(row => row.status),
        consolidation: ownedGlobal ? job.status : 'other', error: ownedGlobal ? job.last_error : null });
      if (marker !== previous) {
        onEvent({ event: 'memory_progress', rootId, ...JSON.parse(marker) });
        previous = marker;
      }
      const extractionFailed = extraction.some(row => row.status === 'error');
      const globalSettled = ownedGlobal && ['done', 'error'].includes(job.status);
      const extractionSettled = extraction.length > 0
        && extraction.every(row => ['done', 'error'].includes(row.status));
      if (!active && rootTurn && (globalSettled || extractionSettled)) {
        lastSettled ??= Date.now();
        if (globalSettled || Date.now() - lastSettled >= 3000) {
          const result = save({
            startedAt, finishedAt: new Date().toISOString(), rootId, binary,
            model: config.model, rootTurnStatus: rootTurn.status,
            extractionJobs: extraction, job, consolidated: ownedGlobal && job.status === 'done',
            passed: !extractionFailed && (!ownedGlobal || job.status === 'done'),
            receiptPath, logPath,
          });
          if (!result.passed) {
            const error = new Error(`Memory pipeline failed: ${job?.last_error || extraction.find(row => row.last_error)?.last_error}`);
            error.result = result;
            throw error;
          }
          return result;
        }
      } else lastSettled = undefined;
      if (!extraction.length && !ownedGlobal && Date.now() - Date.parse(startedAt) > 120000) {
        if (job?.status === 'running') return save({
          rootId, job, superseded: true, extractionJobs: [], passed: false, receiptPath, logPath,
        });
        throw new Error('Memory pipeline did not claim eligible work within two minutes');
      }
      await sleep(pollMs);
    }
    throw new Error('Memory pipeline exceeded its 40-minute deadline');
  } catch (error) {
    error.rootId = rootId;
    error.stderr = stderr;
    if (!error.result) error.result = save({
      startedAt, finishedAt: new Date().toISOString(), rootId, binary, model: config.model,
      passed: false, error: error.message, extractionJobs: extractionJobs(),
      job: db.prepare(JOB_SQL).get(), receiptPath, logPath,
    });
    throw error;
  } finally {
    if (!exited) {
      child.stdin.end();
      await Promise.race([exitPromise, sleep(5000)]);
      if (!exited) {
        child.kill('SIGTERM');
        await Promise.race([exitPromise, sleep(3000)]);
        if (!exited) { child.kill('SIGKILL'); await exitPromise; }
      }
    }
    db.close();
  }
}
