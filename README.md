# AgentLog

[![CI](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml/badge.svg)](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml)

**A local-first black-box flight recorder for AI coding agents.**

Zero cloud. Zero database. One Go binary backed by plain `.jsonl` files.

When Claude Code, Cursor, Codex, Antigravity, or your own scripts burn steps, loop on the same failing command, or break files across sessions—`agentlog` records every step locally, flags loops and failure streaks automatically, and lets you inspect or replay everything in the browser or with `jq`.

## What It Catches

- **Loops:** Automatically flags when the same `(producer, type, payload)` repeats 3+ times in a trace.
- **Failure streaks:** Detects consecutive errors, non-zero exit codes, `nack`s, and dead-letters.
- **Hotspots:** Ranks the most-touched files, commands, and tools across a run.
- **Causality trees:** Groups steps by `trace_id` and indents child events by `parent_id`.
- **Slow gaps:** Computes total trace duration and longest step gap.

## 30-Second Quickstart

### 1. Start the Flight Recorder + Web UI

```bash
go run ./cmd/server -port 8080 -data ./data
```

Open **http://localhost:8080/ui**.

**Auto-discovery is ON by default.** With zero hooks or restarts, `agentlog` scans and tails live `.jsonl` session logs from:
- **Claude Code:** `~/.claude/projects/**/*.jsonl`
- **Codex CLI:** `~/.codex/sessions/**/*.jsonl`
- **Antigravity:** `~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl`

On startup it backfills the last 25 lines of the 3 most recent sessions per agent into the `agents` topic (deduplicated with idempotency keys across restarts), then tails new events live.

Optional watcher flags:
- `-watch-agents=false` — disable auto-discovery
- `-watch-topic=agents` — target topic for discovered sessions
- `-backfill-files=3` — recent session files per agent to backfill on startup
- `-backfill-lines=25` — recent lines per backfilled file

### 2. Record Any Agent or Command Run

```bash
go build -o agentlog ./cmd/cli

# Wrap any command — streams output live, captures exit code, duration & tail
./agentlog record --topic runs --producer coder -- go test ./...

# Analyze recorded runs for loops, failure streaks & hotspots
./agentlog analyze runs
```

### 3. Plug Into Any AI Coding Agent via MCP

```bash
go build -o agentlog-mcp ./cmd/mcp
```

Add to your MCP config (Claude Code, Cursor, Codex, Antigravity, etc.):

```json
{
  "mcpServers": {
    "agentlog": {
      "command": "/path/to/agentlog-mcp",
      "env": {
        "AGENTLOG_URL": "http://localhost:8080"
      }
    }
  }
}
```

Exposed MCP tools: `agentlog_publish`, `agentlog_replay`, `agentlog_trace`, `agentlog_await`, `agentlog_topics`, `agentlog_topic_info`, `agentlog_claim`, `agentlog_ack`, and `agentlog_nack`.

### 4. Inspect Raw Black-Box Logs Anytime

Because everything is stored as plain `.jsonl` on disk (`data/topics/<topic>.jsonl`), standard Unix tools always work:

```bash
tail -f data/topics/runs.jsonl | jq .
```

## Under the Hood

Underneath the flight recorder is a zero-dependency Go event engine:

- **Append-only `.jsonl` storage** with >64KB line support, optional `fsync` (`-sync`), and an in-memory sparse `offset → byte_pos` index.
- **Two consumption modes on one topic:**
  - **Live SSE streaming** (`GET /topics/{topic}/subscribe`) with `Last-Event-ID` / `?offset=` replay-then-tail, heartbeats, and lag catch-up.
  - **Work queue** (`POST /claim`, `/ack`, `/nack`) with leases, retries, and `<topic>.dlq` dead-lettering.
- **Idempotency & auth:** `Idempotency-Key` deduplication, constant-time Bearer token auth (`-token` / `AGENTLOG_TOKEN`), JSON `slog` logs, `/healthz`, and graceful shutdown.

## HTTP API

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/ui` | Embedded Flight Recorder Web UI (Insights, Live Stream, Trace Tree) |
| `GET` | `/healthz` | Liveness probe (always unauthenticated) |
| `GET` | `/topics` | List all topics with `latest_offset` and `size_bytes` |
| `GET` | `/topics/{topic}/info` | Topic metadata plus committed `offset` and `lag` per group |
| `GET` | `/topics/{topic}/analyze` | Flight recorder report (loops, failure streaks, hotspots, trace stats) |
| `POST` | `/topics/{topic}/events` | Publish event (`Idempotency-Key` header or `idempotency_key` field) |
| `GET` | `/topics/{topic}/replay` | Stream NDJSON (`?offset=`, `?limit=`, `?type=`, `?producer=`, `?trace_id=`) |
| `GET` | `/topics/{topic}/subscribe` | SSE stream (`?offset=`, `Last-Event-ID`, filters, keepalives, lag catch-up) |
| `GET` | `/topics/{topic}/await` | Block until a matching event exists/arrives (`?offset=`, `?timeout=`, filters) |
| `GET/POST` | `/topics/{topic}/groups/{group}/offset` | Get or atomically commit consumer group offset |
| `POST` | `/topics/{topic}/groups/{group}/claim` | Claim next task with lease (`204` if empty) |
| `POST` | `/topics/{topic}/groups/{group}/ack` | Acknowledge completed task |
| `POST` | `/topics/{topic}/groups/{group}/nack` | Release for retry or dead-letter to `<topic>.dlq` |

## Development

```bash
go vet ./...
go build ./...
go test -race -v ./...
```

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT
