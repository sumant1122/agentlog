# AgentLog

[![CI](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml/badge.svg)](https://github.com/sumant1122/agentlog/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)

**A dashcam for your AI coding assistant.**

AgentLog runs quietly on your computer and shows you what **Claude Code**, **Codex**, and **Antigravity** are doing—in one simple webpage.

- **No setup or plugins** — just start it and it finds your running AI tools automatically.
- **No cloud or account** — everything stays privately on your computer.
- **Catches stuck AI** — warns you when an AI keeps repeating the same failed step.

---

## Why Use It?

AI coding assistants work fast and do a lot behind the scenes. Sometimes they get stuck in a loop, retry the same mistake over and over, or change a file you didn't expect.

AgentLog watches the activity logs your AI tools already save on your computer and turns them into an easy-to-read dashboard so you can see:

- **Is my AI stuck?** Highlights repeated actions and streaks of errors.
- **What did it touch the most?** Lists the files, commands, and tools used most often.
- **What happened, step by step?** Shows a clean timeline of every session.
- **Watch live.** Updates as your AI works—no need to keep refreshing.

---

## Quick Start

1. Download and start AgentLog:

```bash
git clone https://github.com/sumant1122/agentlog.git
cd agentlog
go run ./cmd/server
```

2. Open **http://localhost:8080/ui** in your browser.
3. Click **`agents`** on the left.

That’s it. Your recent **Claude Code**, **Codex**, and **Antigravity** sessions appear right away, and new activity streams in live.

---

## Which AI Tools Are Detected Automatically?

| AI Tool | Where AgentLog Looks |
| :--- | :--- |
| **Claude Code** | `~/.claude/projects` |
| **Codex** | `~/.codex/sessions` |
| **Antigravity** | `~/.gemini/antigravity/brain` |

By default, AgentLog pulls in the latest activity from your 3 most recent sessions per tool, skips old history, and checks for new steps every 2 seconds. Restarting AgentLog won't create duplicate entries.

---

## The Dashboard

Open **http://localhost:8080/ui** and you'll see three tabs:

1. **Insights** — The health summary. Shows total steps, errors, **loop warnings**, **failure streaks**, and the **files/commands** your AI used the most. Click any session to jump straight to its timeline.
2. **Live Stream** — A real-time feed of every action as it happens, with simple search boxes to filter by action, AI tool, or session.
3. **Trace Tree** — Groups each session together so you can follow what led to what.

---

## Recording Any Command (Optional)

Want to record a terminal command or another AI tool that isn't auto-detected yet?

```bash
go build -o agentlog ./cmd/cli

# Record a command (saves whether it passed or failed, how long it took, and its output)
./agentlog record -- go test ./...

# Print a quick health report in your terminal
./agentlog analyze agents
```

---

## Connect With MCP (Optional)

If you use an AI tool that supports MCP, you can let it read and log directly to AgentLog:

```bash
go build -o agentlog-mcp ./cmd/mcp
```

Add this to your MCP settings:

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

---

## Privacy

- Runs **100% locally** on your machine.
- Does **not** send your code, prompts, or logs to any external service.
- Saves everything as simple, readable text files in `./data/topics/` that you can delete anytime.

---

<details>
<summary><strong>Advanced: Server Flags &amp; Developer API</strong></summary>

### Server Flags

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

### HTTP Endpoints

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/ui` | Web dashboard |
| `GET` | `/healthz` | Health check |
| `GET` | `/topics` | List recorded streams |
| `GET` | `/topics/{topic}/analyze` | Loop warnings, failure streaks, hotspots, session stats |
| `POST` | `/topics/{topic}/events` | Record a custom event |
| `GET` | `/topics/{topic}/replay` | Read past events as JSONL |
| `GET` | `/topics/{topic}/subscribe` | Live event stream (SSE) |
| `GET` | `/topics/{topic}/await` | Wait until a matching event arrives |

### Local Development

Built with the Go standard library (zero external dependencies):

```bash
go vet ./...
go build ./...
go test -race -v ./...
```

</details>

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT
