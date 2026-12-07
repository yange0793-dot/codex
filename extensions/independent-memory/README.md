# Independent Codex Memory

Keep the official Codex CLI independent of local memory-source patches.
The installed plugin injects existing v1 memory guidance at SessionStart
(including resume and compact). A pinned, already-built Codex 0.172.0 worker
retains segmented extraction and independent provider routing.
On resume and fork it reuses an identical memory message already in the active
rollout history. A changed summary or later compaction causes fresh injection.

Both extraction and consolidation use `chatflow/gpt-6.1-sol` through the existing
MixRouter provider. The main conversation's provider, model and effort are
unmodified.

## Installation Layout

- Package: `~/.local/share/codex-memory/package/`
- Pinned worker: `~/.local/share/codex-memory/bin/codex`
- Local marketplace: `package/marketplace/`
- Plugin: `independent-memory@tufu-local`
- Memory: `~/.codex/memories/` and `memories_1.sqlite`
- Worker receipts: `~/.codex/state/independent-memory/`
- Existing consolidation retry state: `~/.codex/state/memory-consolidation-retry/`

The pinned executable's SHA-256 is
`7e9eed54733a81d7d4d945a79f2b267657805836635ad784a40942b2125df856`.
It is a hard link to the verified pre-upgrade executable, outside npm's package
directory. Official CLI updates do not replace it.

Normal sessions disable `features.memories` and keep
`memories.generate_memories=true`: they remain eligible for later extraction.
Do not use `generate_memories=false` to disable the native background pipeline.
The plugin supplies read guidance while the pinned worker enables native
memories only inside its maintenance session.

The existing minute-based LaunchAgent invokes `runtime/worker.mjs`.
The worker skips sessions younger than six hours, preserves the ten-day lookback
and two-rollout batch size, and checks native success watermarks and leases.
Consolidation failures retain the existing bounded 1/5/15-minute retry schedule.
Retries use the same native runner as normal maintenance, with plugin, hook and
MCP settings applied before app-server initialization. Run receipts include thread
and turn lifecycle errors; the matching `lifecycle-*.jsonl` also records process
exit status.
Normal maintenance scans are separated by at least five minutes after a run.
Completed consolidation is revisited after the native six-hour cooldown so
standalone memory notes are also included when there are no new extraction jobs.
Manual maintenance can use:

```sh
node ~/.local/share/codex-memory/package/runtime/worker.mjs --once
```

`--consolidate-now` conditionally clears an idle global job's cooldown for an
explicit maintenance run; it never marks jobs successful or advances watermarks.
`--one-rollout` limits an acceptance run to one eligible historical session.

The plugin's read template is from OpenAI Codex 0.174.0, under Apache-2.0.
It keeps the original summary budget and memory citation instructions.
Codex 0.174.0 pins plugin hook trust with separate `trusted_hash` (declaration)
and `trusted_content_hash` (plugin files) fields. Use the hashes returned by
`hooks/list`; its combined `currentHash` must be split at `/` for these fields.
This package has no Rust build step and does not include the pinned binary.
It is currently configured for this macOS installation.

## Verification

```sh
node --test tests/*.test.mjs
```

Acceptance must establish plugin hook loading in the official CLI, the memory
context in an actual model request, and successful native extraction/consolidation
with actual Chatflow request receipts. Configuration or routing previews alone
are not inference acceptance.
