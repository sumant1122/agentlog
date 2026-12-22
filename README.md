# AgentLog

[![CI](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml/badge.svg)](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml)
![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-zero-success)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)

**Zero-config local flight recorder for AI coding agents.**

Run one Go binary. Immediately see every **Claude Code**, **Codex CLI**, and **Antigravity** session running on your machine—with live timelines, loop detection, hotspots, trace trees, and plain `.jsonl` logs.

> No hooks. No agent restarts. No cloud account. No database.

---

## The Problem

AI coding agents run dozens of tool calls, edits, and shell commands in the background. When one gets stuck repeating a failing test, burns through steps, or breaks something across sessions, your choices are usually:

- Scroll through messy terminal output, or
- Ship every prompt and tool call to a third-party SaaS observability dashboard.

**AgentLog takes a simpler approach:** watch the session logs your agents *already* write to disk, normalize them into a single append-only `.jsonl` black box, and give you instant local visibility in your browser.

---

## 30-Second Quickstart

```bash
git clone https://github.com/sumant1122/agentlog.git
cd agentlog
go run ./cmd/server -port 8080 -data ./data
```

Open **http://localhost:8080/ui** and select the **`agents`** topic.

### Auto-Discovery (ON by default)

On startup, AgentLog automatically discovers and tails:

| Agent | Default Path |
| :--- | :--- |
| **Claude Code** | `~/.claude/projects/**/*.jsonl` |
| **Codex CLI** | `~/.codex/sessions/**/*.jsonl` |
| **Antigravity** | `~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl` |

It backfills the last 25 lines of the 3 most recent sessions per agent so the UI lights up immediately, skips older archives, and live-tails new lines every 2 seconds. Every ingested line gets a deterministic idempotency key (`watch:<hash>:<byte-pos>`), so restarts never create duplicates.

---

## What It Shows You

| Feature | What it does |
| :--- | :--- |
| **Loop Detection** | Flags when the same `(producer, type, payload)` repeats 3+ times in a trace |
| **Failure Streaks** | Detects consecutive errors, non-zero exit codes, `nack`s, and dead-letters |
| **Hotspots** | Ranks the most frequently touched files, commands, and tools |
| **Trace Tree** | Groups steps by `trace_id` and indents parent → child causality via `parent_id` |
| **Live Stream** | Real-time SSE viewer with `type`, `producer`, and `trace_id` filters |
| **Timing & Gaps** | Shows total trace duration and longest step gap |

---

## CLI

Build the CLI once:

```bash
go build -o agentlog ./cmd/cli
```

```bash
# Record any command or agent run into the black box (preserves exit code)
./agentlog record --topic runs --producer coder -- go test ./...

# Analyze recorded sessions for loops, failure streaks, and hotspots
./agentlog analyze agents
./agentlog analyze --trace-id ag-123456 agents

# Inspect topics, lag, and traces
./agentlog topics
./agentlog info agents
./agentlog trace agents ag-123456

# Replay or live-tail with filters
./agentlog replay --offset 0 --limit 20 --type tool_call agents
./agentlog tail --trace-id ag-123456 agents

# Block until a matching event arrives
./agentlog await --trace-id tr-1 --type task_completed --timeout 30s tasks
```

Set `AGENTLOG_URL` or `AGENTLOG_TOKEN` (or pass `--server`) to target a remote or authenticated server.

---

## MCP Server (Zero-Dependency stdio)

Give any MCP-compatible coding agent direct access to publish, query, trace, and coordinate through AgentLog:

```bash
go build -o agentlog-mcp ./cmd/mcp
```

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

Tools: `agentlog_topics`, `agentlog_topic_info`, `agentlog_publish`, `agentlog_replay`, `agentlog_trace`, `agentlog_await`, `agentlog_claim`, `agentlog_ack`, and `agentlog_nack`.

---

## Server Flags

```bash
go run ./cmd/server \
  -port 8080 \
  -data ./data \
  -watch-agents=true \
  -watch-topic=agents \
  -backfill-files=3 \
  -backfill-lines=25 \
  -sync=true \
  -token ""
```

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-port` | `8080` | HTTP listen port |
| `-data` | `data` | Directory for `.jsonl` topic logs and atomic `.offset` files |
| `-watch-agents` | `true` | Auto-discover and tail local Claude Code, Codex, and Antigravity logs |
| `-watch-topic` | `agents` | Target topic for auto-discovered sessions |
| `-backfill-files` | `3` | Recent session files per agent to backfill on startup |
| `-backfill-lines` | `25` | Recent lines per backfilled session file |
| `-sync` | `true` | Call `fsync` after each append |
| `-token` | `""` | Optional bearer token (env: `AGENTLOG_TOKEN`; `/healthz` and `/ui` exempt) |

---

## Plain `.jsonl` — Always Unix-Friendly

Your data is never locked inside a binary format. Inspect it anytime with standard tools:

```bash
tail -f data/topics/agents.jsonl | jq .
```

---

## HTTP API

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/ui` | Embedded Flight Recorder Web UI (Insights, Live Stream, Trace Tree) |
| `GET` | `/healthz` | Liveness probe (always unauthenticated) |
| `GET` | `/topics` | List all topics with `latest_offset` and `size_bytes` |
| `GET` | `/topics/{topic}/info` | Topic metadata plus committed `offset` and `lag` per group |
| `GET` | `/topics/{topic}/analyze` | Loop detection, failure streaks, hotspots, and trace summaries |
| `POST` | `/topics/{topic}/events` | Publish event (`Idempotency-Key` header or `idempotency_key` field) |
| `GET` | `/topics/{topic}/replay` | Stream NDJSON (`?offset=`, `?limit=`, `?type=`, `?producer=`, `?trace_id=`) |
| `GET` | `/topics/{topic}/subscribe` | SSE stream (`?offset=`, `Last-Event-ID`, filters, keepalives, lag catch-up) |
| `GET` | `/topics/{topic}/await` | Block until a matching event exists/arrives (`?offset=`, `?timeout=`, filters) |
| `GET/POST` | `/topics/{topic}/groups/{group}/offset` | Get or atomically commit consumer group offset |
| `POST` | `/topics/{topic}/groups/{group}/claim` | Claim next task with lease (`204` if empty) |
| `POST` | `/topics/{topic}/groups/{group}/ack` | Acknowledge completed task |
| `POST` | `/topics/{topic}/groups/{group}/nack` | Release for retry or dead-letter to `<topic>.dlq` |

---

## Under the Hood

Pure Go standard library (`go.mod` has zero external dependencies):

- **Storage:** Append-only `.jsonl` files with >64KB payload support, optional `fsync`, and an in-memory sparse `offset → byte_pos` index (every 64 events) for fast seeks.
- **Reliability:** Atomic write-temp-`fsync`-rename offsets, `Idempotency-Key` deduplication, competing consumer leases with expiry reclaim, retries, and `<topic>.dlq` dead-lettering.
- **Operations:** Lag-aware SSE fan-out, constant-time bearer auth, JSON `slog` logging, `/healthz`, and graceful `SIGINT`/`SIGTERM` shutdown.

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
