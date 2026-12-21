# AgentLog

[![CI](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml/badge.svg)](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml)

**The zero-dependency message bus and flight recorder for multi-agent AI workflows.**

Kafka's replayability, SQS's leases & dead-letter queues, and `tail -f`'s debuggability—in a single Go binary backed by plain `.jsonl` files.

## Why AgentLog?

Modern AI providers make it easy to run subagents *inside a single session*. The moment you coordinate **across vendors, processes, or languages**—or want durable work queues and readable history on your own disk—you still need a neutral hub.

- **Single binary, zero dependencies:** Pure Go stdlib. No Kafka, Redis, or RabbitMQ to run.
- **Plain `.jsonl` storage:** Inspect, grep, or pipe any topic with `cat`, `tail -f`, or `jq`.
- **Two consumption modes on one topic:**
  - **Broadcast / Stream (SSE):** Replay-then-tail with `?offset=N` or `Last-Event-ID`, heartbeats, and automatic lag catch-up.
  - **Work Queue:** Competing consumers with time-limited leases, `ack`/`nack`, retries, and automatic `<topic>.dlq` dead-lettering.
- **Agent-native primitives:** `trace_id`, `parent_id`, `Idempotency-Key` deduplication, exact-match filtering (`type`, `producer`, `trace_id`), and blocking `/await` correlation.
- **Production hygiene:** Sparse byte-offset indexing (every 64 events) for fast seeks, atomic `(topic, group)` offset commits, `fsync`-safe writes, >64KB payload support, path traversal protection, optional bearer token auth, JSON `slog` logs, `/healthz`, and graceful shutdown.

## Architecture

```text
  Planner Agent ──POST /events──► [ tasks.jsonl ] ──SSE──► Observer / CLI tail
                                        │
                      ┌─────────────────┴─────────────────┐
                      ▼                                   ▼
            Replay / Trace / Await             Competing Workers (Queue)
         (GET /replay, /await, trace)       (POST /claim → /ack or /nack)
                                                          │ (after max retries)
                                                          ▼
                                                  [ tasks.dlq.jsonl ]
```

- **Logs:** `data/topics/<topic>.jsonl` (append-only, human-readable, sparse in-memory `offset → byte_pos` index)
- **Offsets:** `data/offsets/<topic>/<group>.offset` (written atomically via temp file + `fsync` + `rename`)
- **Broker:** Lag-aware in-memory pub/sub fanning out to SSE subscribers and `/await` waiters
- **Queue:** Per-`(topic, group)` leases with expiry reclaim, retry counts, and `<topic>.dlq`

## Quick Start

### Start the Server

```bash
go run ./cmd/server -port 8080 -data ./data
```

Server flags:
- `-port` — HTTP port (default `8080`)
- `-data` — Data directory for topics and offsets (default `data`)
- `-sync` — `fsync` topic log after each append (default `true`)
- `-token` — Optional bearer token for API auth (env: `AGENTLOG_TOKEN`; `/healthz` is always unauthenticated)

### Live Web UI

When the server is running, open `http://localhost:8080/ui` (`/` redirects to `/ui`).

- **Topics & Lag:** Browse all topics with latest offset and consumer group lag badges.
- **Live Stream:** Real-time SSE streaming with `type`, `producer`, and `trace_id` filtering.
- **Trace Tree:** Groups events by `trace_id` and indents child events using `parent_id`.
- **Publish Form:** Send test events directly from the browser.
- **Auth-ready:** If `-token` is enabled, paste the bearer token in the top bar (stored in `sessionStorage`).

### MCP Server (stdio)

Give any MCP-compatible AI agent (Claude Code, Cursor, Codex, Antigravity, etc.) direct access to `agentlog`:

```bash
go build -o agentlog-mcp ./cmd/mcp
```

Example MCP config:

```json
{
  "mcpServers": {
    "agentlog": {
      "command": "/path/to/agentlog-mcp",
      "env": {
        "AGENTLOG_URL": "http://localhost:8080",
        "AGENTLOG_TOKEN": ""
      }
    }
  }
}
```

Exposed tools: `agentlog_topics`, `agentlog_topic_info`, `agentlog_publish`, `agentlog_replay`, `agentlog_trace`, `agentlog_await`, `agentlog_claim`, `agentlog_ack`, and `agentlog_nack`.

### CLI

Build once:

```bash
go build -o agentlog ./cmd/cli
```

Override the server or auth token via flags or environment variables (`AGENTLOG_URL`, `AGENTLOG_TOKEN`):

```bash
# List topics and inspect lag
./agentlog topics
./agentlog info tasks

# Publish an event (with trace metadata and idempotency key)
./agentlog publish --producer planner --trace-id tr-1 --idempotency-key req-1 \
  tasks task_created '{"task": "research transformers"}'

# Replay history (with optional offset, limit, and filters)
./agentlog replay --offset 0 --limit 20 --type task_created tasks

# Inspect a full trace
./agentlog trace tasks tr-1

# Stream live (optional --offset replays first, then tails seamlessly)
./agentlog tail --offset 0 --trace-id tr-1 tasks

# Block until a matching event arrives
./agentlog await --trace-id tr-1 --type task_completed --timeout 30s tasks

# Consumer group offsets
./agentlog offset commit tasks workers 5
./agentlog offset get tasks workers
```

## HTTP API Reference

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Liveness probe (always unauthenticated) |
| `GET` | `/topics` | List all topics with `latest_offset` and `size_bytes` |
| `GET` | `/topics/{topic}/info` | Topic metadata plus committed `offset` and `lag` per group |
| `POST` | `/topics/{topic}/events` | Publish event (`Idempotency-Key` header or `idempotency_key` field) |
| `GET` | `/topics/{topic}/replay` | Stream NDJSON (`?offset=`, `?limit=`, `?type=`, `?producer=`, `?trace_id=`) |
| `GET` | `/topics/{topic}/subscribe` | SSE stream (`?offset=`, `Last-Event-ID`, filters, keepalives, lag catch-up) |
| `GET` | `/topics/{topic}/await` | Block until a matching event exists/arrives (`?offset=`, `?timeout=`, filters) |
| `GET` | `/topics/{topic}/groups/{group}/offset` | Get committed offset |
| `POST` | `/topics/{topic}/groups/{group}/offset` | Commit offset (`{"offset": N}`) |
| `POST` | `/topics/{topic}/groups/{group}/claim` | Claim next task (`{"lease":"30s","max_retries":3}`; `204` if empty) |
| `POST` | `/topics/{topic}/groups/{group}/ack` | Ack in-flight task (`{"offset": N}`) |
| `POST` | `/topics/{topic}/groups/{group}/nack` | Nack for retry or dead-letter to `<topic>.dlq` (`{"offset": N, "reason": "..."}`) |

### Examples with `curl`

**Publish:**
```bash
curl -X POST http://localhost:8080/topics/tasks/events \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: task-001" \
  -d '{
    "producer": "planner",
    "type": "task_created",
    "trace_id": "tr-1",
    "payload": {"task": "summarize docs"}
  }'
```

**Claim → Ack:**
```bash
curl -X POST http://localhost:8080/topics/tasks/groups/workers/claim \
  -H "Content-Type: application/json" \
  -d '{"lease": "30s", "max_retries": 3}'

curl -X POST http://localhost:8080/topics/tasks/groups/workers/ack \
  -H "Content-Type: application/json" \
  -d '{"offset": 1}'
```

**Replay-then-tail (SSE):**
```bash
curl -N -H "Last-Event-ID: 0" "http://localhost:8080/topics/tasks/subscribe?trace_id=tr-1"
```

**Direct Unix inspection:**
```bash
cat data/topics/tasks.jsonl
tail -f data/topics/tasks.jsonl | jq .
```

## Development

```bash
go vet ./...
go build ./...
go test -race -v ./...
```

## Roadmap

- [x] Hardened append-only log engine (>64KB lines, `fsync`, sparse byte-offset index)
- [x] Atomic per-`(topic, group)` offset tracking and lag API
- [x] Replay-then-tail SSE with `Last-Event-ID`, keepalives, and lag catch-up
- [x] Filtering (`type`, `producer`, `trace_id`), `parent_id`, idempotency keys, and `/await`
- [x] Competing consumer work-queue with leases, retries, and dead-letter queue
- [x] Optional bearer token auth, `slog` structured logging, and `/healthz`
- [x] MCP server (`cmd/mcp`) for zero-code integration with AI coding agents
- [x] Embedded live Web UI (`/ui`) with topic explorer, live stream, and trace tree view
- [ ] Log segmentation & retention policies

## Contributing

Contributions are welcome! Feel free to open issues or submit pull requests. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT
