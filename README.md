# Pi Agent Drip

Two JavaScript libraries for streaming [Pi](https://github.com/badlogic/pi-mono) coding agent sessions to a client over WebSocket or TCP. A server-side **producer** (Node.js) and a client-side **consumer** (any platform — browser, native app, terminal).

## The Problem

Pi's `--mode rpc` emits events as NDJSON — each event is a complete JSON object on its own line. The standard approach to displaying a session remotely is to forward these objects to the client. This works, but each object carries its full structure overhead (keys, braces, brackets). On slow connections (mobile 3G/4G, spotty 5G), syncing a session this way is wasteful. A typical Pi session produces 100–600KB of content. On reconnect or initial load, re-sending everything the client already has blocks the UI.

## The Approach

Instead of forwarding discrete JSON objects, we treat each session as a **single append-only character stream**. The producer compacts Pi's events into a denser JSONL format and writes it progressively. The client caches its position in this stream locally. On reconnect, it tells the server "I have N characters" and receives only the remainder — the minimum bytes needed to catch up.

The consumer is an incremental JSON parser that extracts structured view events from this stream as chunks arrive, without waiting for complete JSON lines. During live streaming, it emits rendering events (text deltas, tool output) from in-progress JSONL lines that aren't closed yet.

```
Pi (--mode rpc) ──stdout──→ Producer ──→ (character stream) ──→ Consumer ──→ view events
```

## Server Setup

A session has two phases: **replay** (loading existing history from the JSONL file) and **live** (streaming new events from Pi RPC). The producer handles both, writing to the same append-only content buffer.

### 1. Initialize: replay the session file

On server start (or when a client first requests a session), read the existing JSONL file and feed each line to the producer. This builds the content buffer that clients sync against.

```js
const fs = require('fs');
const { createProducer } = require('./lib-producer');

let contentBuffer = '';
const producer = createProducer(chunk => contentBuffer += chunk);
const streamId = producer.emitStreamStart();

const raw = fs.readFileSync('/path/to/session.jsonl', 'utf8');
for (const line of raw.split('\n')) {
  if (!line.trim()) continue;
  try { producer.handleSessionLine(JSON.parse(line)); } catch {}
}
// contentBuffer now contains the full session, ready to serve to clients
```

### 2. Live: connect to Pi RPC

Pi's RPC mode is a bidirectional NDJSON protocol over stdin/stdout. Spawn Pi, read events from stdout, write commands to stdin:

```js
const { spawn } = require('child_process');
const readline = require('readline');

const pi = spawn('pi', [
  '--mode', 'rpc',
  '--session', '/path/to/session.jsonl',
]);

const rl = readline.createInterface({ input: pi.stdout });
rl.on('line', line => {
  try { producer.handleEvent(JSON.parse(line)); } catch {}
});

// Send a prompt
pi.stdin.write(JSON.stringify({ type: 'prompt', message: 'Hello' }) + '\n');

// Abort current generation
pi.stdin.write(JSON.stringify({ type: 'abort' }) + '\n');
```

Both `handleSessionLine` (replay) and `handleEvent` (live) write to the same content buffer through the same producer. From the consumer's perspective they are indistinguishable.

### Server restart and stream identity

The `stream_start` line contains a unique ID generated per producer instance. When the server restarts, a new producer replays the JSONL file — but the output may differ slightly from what was previously streamed live (field ordering, escaping). The character offsets shift, so cached client content is no longer aligned.

The client detects this by comparing the stream ID in incoming chunks against its cached stream ID. If they differ, it must **discard its entire cache and view**, and re-ingest from offset 0. The consumer emits a `stream_start` event with the new ID — the client should treat this as a signal to clear and rebuild.

This is a tradeoff: as long as the server stays up, sync is optimal (pure delta). A server restart costs one full re-sync per client.

## Consumer: View Events

The consumer is a platform-agnostic event emitter. Feed it character chunks from the stream, and it emits structured events describing **edits to a view**. What the view is — DOM, native UI, terminal — doesn't matter. The events describe a sequence of cards being created and content being appended to them.

```js
const { createConsumer } = require('./lib-consumer');

const consumer = createConsumer(event => {
  // Handle view event
});

consumer.feedChunk(receivedData);
```

### View Structure

The consumer's events describe this structure:

- **User card** — a user message. Created on `user_start`, text streamed via `user_text`, closed on `user_end`.
- **Assistant card** — an assistant response. Created on `assistant_start`. Contains sub-sections:
  - *Thinking* — `thinking_start` → `thinking_delta`* → `thinking_end`
  - *Text* — `text_start` → `text_delta`* → `text_end`
  - *Tool calls* — `tool_call_start` (with `name` and `id`) → `tool_call_args_delta`* → `tool_call_end`
  - Closed on `assistant_end` (carries `usage`, `stopReason`).
- **Tool result card** — output from a tool execution. Created on `tool_result_start` (with `toolCallId`, `toolName`), content streamed via `tool_result_delta`, closed on `tool_result_end`.

Every `_start` has a matching `_end`. Delta events carry a `text` field with the new content chunk.

### Event Reference

| Event | Fields | Meaning |
|-------|--------|---------|
| `stream_start` | `id` | New stream; if id differs from cached, discard cache |
| `session` | `id`, `timestamp`, `cwd` | Session metadata |
| `model_change` | `provider`, `modelId` | Model switch |
| `user_start` | `timestamp` | Begin user card |
| `user_text` | `text` | Append to user card |
| `user_end` | `timestamp` | Close user card |
| `assistant_start` | `timestamp` | Begin assistant card |
| `thinking_start` | | Begin thinking section |
| `thinking_delta` | `text` | Append to thinking |
| `thinking_end` | | Close thinking section |
| `text_start` | | Begin text section |
| `text_delta` | `text` | Append to text |
| `text_end` | | Close text section |
| `tool_call_start` | `name`, `id` | Begin tool call (inside assistant card) |
| `tool_call_args_delta` | `text` | Append to tool call arguments (raw JSON) |
| `tool_call_end` | | Close tool call |
| `assistant_end` | `usage`, `stopReason`, `errorMessage` | Close assistant card |
| `tool_execution_start` | `toolCallId`, `toolName` | Tool is about to run |
| `tool_result_start` | `toolCallId`, `toolName`, `replace` | Begin tool result card |
| `tool_result_delta` | `text` | Append to tool result |
| `tool_result_error` | `isError` | Error flag for this result |
| `tool_result_end` | `final`, `timestamp` | Close tool result card |

### Tool Result Streaming and Interleaving

Tool results (primarily from bash) are streamed as they execute. When Pi runs a single tool, the producer opens one JSONL line and streams its output continuously — one `tool_result_start`, many `tool_result_delta`s, one `tool_result_end`.

When Pi runs multiple tools and their output interleaves (data arrives for tool A, then tool B, then tool A again), the producer **closes the current tool's JSONL line and opens a new one** each time the active tool changes. Each line carries the `toolCallId`, so the consumer (and your view) knows which tool result card to append to.

Concretely: if tool A is streaming, then a chunk arrives for tool B, the producer closes A's line, opens a new line for B, and when A resumes, closes B's line and opens a new one for A. The `toolCallId` on each `tool_result_start` tells you which card to target. Your view implementation should maintain a map of tool result cards by `toolCallId` and route deltas accordingly.

When a tool result's final content differs from what was streamed (e.g. Pi truncated a large output), the producer emits a correction — a `tool_result_start` with `replace: true` for that `toolCallId`. The view should clear that card's content and replace it with the incoming deltas.

## Delta Sync

The server maintains the content buffer (accumulated producer output) per session. Each connected client tracks its character offset into this buffer.

```
Client connects:     "I have 42,000 characters for session X"
Server responds:     characters 42,001 onward
Client disconnects, reconnects later: "I have 58,000 characters"
Server responds:     characters 58,001 onward
```

The client persists its content cache locally (IndexedDB, SQLite, flat file — whatever suits the platform). On cold start, it serves the cached content to the consumer immediately, then requests the delta from the server.

## Installation

```bash
npm install pi-agent-drip
```

Or copy `lib-producer.js` and `lib-consumer.js` directly. The producer depends on Node.js `crypto`. The consumer has zero dependencies and runs anywhere JavaScript runs.

## License

MIT
