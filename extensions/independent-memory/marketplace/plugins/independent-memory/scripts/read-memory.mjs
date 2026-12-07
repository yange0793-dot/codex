import { appendFileSync, createReadStream, mkdirSync, readFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));

export function summaryPreview(text, byteLimit = 10000) {
  const characters = Array.from(text.trim());
  if (Buffer.byteLength(text.trim()) <= byteLimit) return text.trim();
  const take = (items, limit) => {
    const result = [];
    let used = 0;
    for (const character of items) {
      used += Buffer.byteLength(character);
      if (used > limit) break;
      result.push(character);
    }
    return result;
  };
  const head = take(characters, Math.floor(byteLimit / 2)).join('');
  const tail = take(characters.toReversed(), Math.floor(byteLimit / 2)).reverse().join('');
  return `${head}\n\n[Memory summary shortened; search MEMORY.md for task details.]\n\n${tail}`;
}

export function readMemory(codexHome) {
  const root = path.join(codexHome, 'memories');
  let summary;
  try {
    summary = readFileSync(path.join(root, 'memory_summary.md'), 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') return '';
    throw error;
  }
  if (!summary.trim()) return '';
  return readFileSync(path.join(here, 'read-path.md'), 'utf8')
    .replaceAll('{{ base_path }}', root)
    .replace('{{ memory_summary }}', summaryPreview(summary));
}

export async function needsInjection(input, context) {
  if (!['resume', 'fork'].includes(input.source) || !input.transcript_path) return true;
  let present = false;
  const stream = createReadStream(input.transcript_path, { encoding: 'utf8' });
  const lines = createInterface({ input: stream, crlfDelay: Infinity });
  try {
    for await (const line of lines) {
      let record;
      try { record = JSON.parse(line); } catch { continue; }
      // Compaction can remove a prior hook message from the active history.
      if (record.type === 'compacted') present = false;
      if (record.type === 'response_item' && record.payload?.type === 'message'
          && record.payload.role === 'developer'
          && record.payload.content?.some(item => item.text === context)) present = true;
    }
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  } finally {
    lines.close();
    stream.destroy();
  }
  return !present;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const input = JSON.parse(readFileSync(0, 'utf8') || '{}');
    const codexHome = process.env.CODEX_HOME || path.join(os.homedir(), '.codex');
    const context = readMemory(codexHome);
    const inject = context && await needsInjection(input, context);
    if (context) {
      process.stdout.write(`${JSON.stringify(inject ? {
        hookSpecificOutput: { hookEventName: 'SessionStart', additionalContext: context },
      } : {})}\n`);
      const state = path.join(codexHome, 'state', 'independent-memory');
      mkdirSync(state, { recursive: true });
      appendFileSync(path.join(state, 'read-events.jsonl'), `${JSON.stringify({
        at: new Date().toISOString(), sessionId: input.session_id,
        source: input.source, bytes: inject ? Buffer.byteLength(context) : 0,
        injected: Boolean(inject),
      })}\n`, { mode: 0o600 });
    } else {
      process.stdout.write('{}\n');
    }
  } catch (error) {
    console.error(`independent-memory: ${error.message}`);
    process.exitCode = 1;
  }
}
