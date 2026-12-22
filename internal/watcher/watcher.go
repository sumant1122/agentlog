package watcher

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	"github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/pkg/events"
)

const (
	DefaultTopic          = "agents"
	DefaultPollInterval   = 2 * time.Second
	DefaultBackfillFiles  = 3
	DefaultBackfillLines  = 25
	maxPreviewChars       = 240
	defaultReadBufferSize = 64 * 1024
)

type Source struct {
	Producer string
	Root     string
	Suffix   string // optional exact relative suffix filter (e.g. "transcript.jsonl")
}

type Config struct {
	Topic         string
	PollInterval  time.Duration
	BackfillFiles int
	BackfillLines int
	Sources       []Source
	Logger        *slog.Logger
}

// DefaultSources returns the standard local session log locations for supported AI coding agents.
func DefaultSources() []Source {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	return []Source{
		{Producer: "claude", Root: filepath.Join(home, ".claude", "projects"), Suffix: ".jsonl"},
		{Producer: "codex", Root: filepath.Join(home, ".codex", "sessions"), Suffix: ".jsonl"},
		{Producer: "antigravity", Root: filepath.Join(home, ".gemini", "antigravity", "brain"), Suffix: "transcript.jsonl"},
		{Producer: "opencode", Root: filepath.Join(home, ".local", "share", "opencode"), Suffix: ".jsonl"},
		{Producer: "hermes", Root: filepath.Join(home, ".hermes", "sessions"), Suffix: ".jsonl"},
	}
}

// ParseCustomSource parses "name=/path/to/dir" (or "/path/to/dir" defaulting producer to dir basename).
func ParseCustomSource(spec string) (Source, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return Source{}, fmt.Errorf("empty watch-dir spec")
	}
	producer := ""
	root := spec
	if parts := strings.SplitN(spec, "=", 2); len(parts) == 2 {
		producer = strings.TrimSpace(parts[0])
		root = strings.TrimSpace(parts[1])
	}
	if root == "" {
		return Source{}, fmt.Errorf("missing directory in watch-dir %q", spec)
	}
	if strings.HasPrefix(root, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			root = filepath.Join(home, root[2:])
		}
	}
	if producer == "" {
		producer = filepath.Base(filepath.Clean(root))
		if producer == "" || producer == "." || producer == "/" {
			producer = "custom"
		}
	}
	return Source{Producer: producer, Root: root, Suffix: ".jsonl"}, nil
}

type Watcher struct {
	cfg     Config
	engine  *log.FileEventLog
	broker  *broker.Broker
	mu      sync.Mutex
	offsets map[string]int64
}

func New(engine *log.FileEventLog, b *broker.Broker, cfg Config) *Watcher {
	if cfg.Topic == "" {
		cfg.Topic = DefaultTopic
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.BackfillFiles < 0 {
		cfg.BackfillFiles = 0
	}
	if cfg.BackfillLines < 0 {
		cfg.BackfillLines = 0
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Watcher{
		cfg:     cfg,
		engine:  engine,
		broker:  b,
		offsets: make(map[string]int64),
	}
}

// Start runs the discovery and tail loop until ctx is canceled.
func (w *Watcher) Start(ctx context.Context) {
	// Initial scan with optional recent backfill so active sessions show up immediately.
	w.scan(true)

	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.scan(false)
		}
	}
}

type discoveredFile struct {
	path     string
	producer string
	modTime  time.Time
	size     int64
}

func discoverSource(src Source) []discoveredFile {
	info, err := os.Stat(src.Root)
	if err != nil || !info.IsDir() {
		return nil
	}
	var out []discoveredFile
	_ = filepath.WalkDir(src.Root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		if src.Suffix != "" && !strings.HasSuffix(path, src.Suffix) {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		out = append(out, discoveredFile{
			path:     path,
			producer: src.Producer,
			modTime:  fi.ModTime(),
			size:     fi.Size(),
		})
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		return out[i].modTime.After(out[j].modTime)
	})
	return out
}

func (w *Watcher) scan(initial bool) {
	for _, src := range w.cfg.Sources {
		files := discoverSource(src)
		if initial && len(files) > 0 {
			w.cfg.Logger.Info("watcher_discovered",
				"producer", src.Producer,
				"root", src.Root,
				"files", len(files),
			)
		}
		for i, f := range files {
			w.mu.Lock()
			_, seen := w.offsets[f.path]
			w.mu.Unlock()

			if !seen {
				if initial && i < w.cfg.BackfillFiles && w.cfg.BackfillLines > 0 {
					startPos := findTailStart(f.path, w.cfg.BackfillLines)
					w.mu.Lock()
					w.offsets[f.path] = startPos
					w.mu.Unlock()
				} else if initial {
					// Skip older historical files on startup; only tail new lines going forward.
					w.mu.Lock()
					w.offsets[f.path] = f.size
					w.mu.Unlock()
					continue
				} else {
					// Newly created session file after startup: read from byte 0.
					w.mu.Lock()
					w.offsets[f.path] = 0
					w.mu.Unlock()
				}
			}

			w.ingestFile(f)
		}
	}
}

func findTailStart(path string, maxLines int) int64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		return 0
	}

	// Read at most the last 512 KiB to locate recent line boundaries quickly.
	const maxWindow = 512 * 1024
	offset := int64(0)
	if st.Size() > maxWindow {
		offset = st.Size() - maxWindow
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return 0
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return 0
	}

	// Track newline positions and pick the start of the last maxLines lines.
	lines := 0
	for i := len(data) - 1; i >= 0; i-- {
		if data[i] == '\n' {
			if i == len(data)-1 {
				continue
			}
			lines++
			if lines >= maxLines {
				return offset + int64(i+1)
			}
		}
	}
	// If we started mid-file and didn't hit maxLines newlines, advance to first full line.
	if offset > 0 {
		if idx := bytes.IndexByte(data, '\n'); idx >= 0 {
			return offset + int64(idx+1)
		}
	}
	return offset
}

func (w *Watcher) ingestFile(df discoveredFile) {
	w.mu.Lock()
	pos := w.offsets[df.path]
	w.mu.Unlock()

	if df.size < pos {
		// File was truncated or rotated.
		pos = 0
	}
	if df.size == pos {
		return
	}

	f, err := os.Open(df.path)
	if err != nil {
		return
	}
	defer f.Close()

	if _, err := f.Seek(pos, io.SeekStart); err != nil {
		return
	}

	reader := bufio.NewReaderSize(f, defaultReadBufferSize)
	curPos := pos
	for {
		line, err := reader.ReadBytes('\n')
		linePos := curPos
		curPos += int64(len(line))

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			// Only process complete newline-terminated lines so partial writes aren't torn.
			if err == nil || len(trimmed) > 0 && bytes.HasSuffix(trimmed, []byte("}")) {
				if ev, ok := NormalizeLine(df.producer, df.path, linePos, trimmed); ok {
					off, dup, appendErr := w.engine.AppendWithStatus(w.cfg.Topic, ev)
					if appendErr == nil && !dup {
						ev.Offset = off
						if w.broker != nil {
							w.broker.Broadcast(w.cfg.Topic, ev)
						}
					}
				}
			} else if errors.Is(err, io.EOF) {
				// Rewind offset to before the partial line.
				curPos = linePos
				break
			}
		}
		if err != nil {
			break
		}
	}

	w.mu.Lock()
	w.offsets[df.path] = curPos
	w.mu.Unlock()
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(Bearer\s+)[A-Za-z0-9._\-]{16,}`),
	regexp.MustCompile(`\bsk-[A-Za-z0-9_\-]{16,}\b`),
	regexp.MustCompile(`\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b`),
	regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`),
	regexp.MustCompile(`\bAIza[0-9A-Za-z\-_]{20,}\b`),
	regexp.MustCompile(`\bxox[baprs]-[0-9A-Za-z\-]{16,}\b`),
	regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
}

// RedactSecrets masks common API keys and bearer tokens before persisting log previews.
func RedactSecrets(s string) string {
	for i, re := range secretPatterns {
		if i == 0 {
			s = re.ReplaceAllString(s, "${1}[REDACTED]")
		} else {
			s = re.ReplaceAllString(s, "[REDACTED]")
		}
	}
	return s
}

func truncate(s string) string {
	s = RedactSecrets(strings.TrimSpace(s))
	if len(s) <= maxPreviewChars {
		return s
	}
	return s[:maxPreviewChars] + "…"
}

func parseTimestamp(raw interface{}) int64 {
	if s, ok := raw.(string); ok && s != "" {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UnixMilli()
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return t.UnixMilli()
		}
	}
	return time.Now().UnixMilli()
}

func sessionTraceID(producer, path string, obj map[string]interface{}) string {
	if producer == "antigravity" {
		// .../.gemini/antigravity/brain/<conv-id>/.system_generated/logs/transcript.jsonl
		dir := filepath.Dir(filepath.Dir(filepath.Dir(path)))
		if base := filepath.Base(dir); base != "" && base != "." && base != "/" {
			if len(base) > 12 {
				base = base[:12]
			}
			return "ag-" + base
		}
	}
	if sid, ok := obj["sessionId"].(string); ok && sid != "" {
		if len(sid) > 12 {
			sid = sid[:12]
		}
		return producer + "-" + sid
	}
	base := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if len(base) > 20 {
		base = base[len(base)-20:]
	}
	return producer + "-" + base
}

// NormalizeLine converts a single JSONL record from Claude Code, Codex, Antigravity,
// or a generic JSONL log into a normalized agentlog Event.
func NormalizeLine(producer, path string, linePos int64, line []byte) (events.Event, bool) {
	var obj map[string]interface{}
	if err := json.Unmarshal(line, &obj); err != nil {
		return events.Event{}, false
	}

	ev := events.Event{
		Producer:       producer,
		TraceID:        sessionTraceID(producer, path, obj),
		IdempotencyKey: fmt.Sprintf("watch:%s:%d", shortHash(path), linePos),
	}

	switch producer {
	case "antigravity":
		return normalizeAntigravity(ev, obj)
	case "codex":
		return normalizeCodex(ev, obj)
	case "claude":
		return normalizeClaude(ev, obj)
	default:
		return normalizeGeneric(ev, obj)
	}
}

func normalizeGeneric(ev events.Event, obj map[string]interface{}) (events.Event, bool) {
	ev.Timestamp = parseTimestamp(obj["timestamp"])
	if ev.Timestamp == 0 {
		ev.Timestamp = parseTimestamp(obj["created_at"])
	}
	if t, ok := obj["type"].(string); ok && t != "" {
		ev.Type = t
	} else if r, ok := obj["role"].(string); ok && r != "" {
		ev.Type = r
	} else {
		ev.Type = "step"
	}

	payload := map[string]interface{}{}
	// Copy common harness fields so Insights, hotspots, tokens, and cost work automatically.
	for _, k := range []string{"model", "tool", "command", "cmd", "file", "path", "error", "status", "exit_code", "input_tokens", "output_tokens", "cache_read_tokens"} {
		if v, ok := obj[k]; ok && v != nil {
			if s, isStr := v.(string); isStr {
				payload[k] = truncate(s)
			} else {
				payload[k] = v
			}
		}
	}
	if msg, ok := obj["content"].(string); ok && msg != "" {
		payload["preview"] = truncate(msg)
	} else if msg, ok := obj["message"].(string); ok && msg != "" {
		payload["preview"] = truncate(msg)
	}
	if usage, ok := obj["usage"].(map[string]interface{}); ok {
		if _, has := payload["input_tokens"]; !has {
			if v, ok := usage["input_tokens"]; ok {
				payload["input_tokens"] = v
			}
		}
		if _, has := payload["output_tokens"]; !has {
			if v, ok := usage["output_tokens"]; ok {
				payload["output_tokens"] = v
			}
		}
	}
	ev.Payload = payload
	return ev, true
}

func normalizeAntigravity(ev events.Event, obj map[string]interface{}) (events.Event, bool) {
	ev.Timestamp = parseTimestamp(obj["created_at"])
	rawType, _ := obj["type"].(string)
	if rawType == "" {
		return events.Event{}, false
	}

	payload := map[string]interface{}{
		"source_file": "transcript.jsonl",
	}
	if step, ok := obj["step_index"]; ok {
		payload["step_index"] = step
	}
	if model, ok := obj["model"].(string); ok && model != "" {
		payload["model"] = model
	}
	if inTok, ok := obj["input_tokens"]; ok {
		payload["input_tokens"] = inTok
	}
	if outTok, ok := obj["output_tokens"]; ok {
		payload["output_tokens"] = outTok
	}
	if cacheTok, ok := obj["cache_read_tokens"]; ok {
		payload["cache_read_tokens"] = cacheTok
	}
	if ec, ok := obj["exit_code"]; ok {
		payload["exit_code"] = ec
	}
	if status, ok := obj["status"].(string); ok && status != "" {
		payload["status"] = status
	}

	if calls, ok := obj["tool_calls"].([]interface{}); ok && len(calls) > 0 {
		if first, ok := calls[0].(map[string]interface{}); ok {
			if name, ok := first["name"].(string); ok && name != "" {
				payload["tool"] = name
			}
			if args, ok := first["args"].(map[string]interface{}); ok {
				for _, k := range []string{"CommandLine", "Path", "Target", "query", "toolSummary"} {
					if s, ok := args[k].(string); ok && s != "" {
						if k == "CommandLine" {
							payload["command"] = truncate(s)
						} else if k == "Path" {
							payload["file"] = s
						} else {
							payload["summary"] = truncate(s)
						}
					}
				}
			}
		}
		ev.Type = "tool_call"
	} else if c, ok := obj["content"].(string); ok && c != "" {
		payload["preview"] = truncate(c)
		ev.Type = strings.ToLower(rawType)
	} else {
		ev.Type = strings.ToLower(rawType)
	}

	ev.Payload = payload
	return ev, true
}

func normalizeCodex(ev events.Event, obj map[string]interface{}) (events.Event, bool) {
	ev.Timestamp = parseTimestamp(obj["timestamp"])
	rawType, _ := obj["type"].(string)
	// Skip very noisy metadata records so the timeline stays readable.
	if rawType == "world_state" || rawType == "turn_context" {
		return events.Event{}, false
	}

	payload := map[string]interface{}{
		"record_type": rawType,
	}
	ev.Type = rawType
	if ev.Type == "" {
		ev.Type = "codex_event"
	}

	if p, ok := obj["payload"].(map[string]interface{}); ok {
		if pt, ok := p["type"].(string); ok && pt != "" {
			ev.Type = pt
		}
		if name, ok := p["name"].(string); ok && name != "" {
			payload["tool"] = name
		}
		if role, ok := p["role"].(string); ok && role != "" {
			payload["role"] = role
		}
		if cmd, ok := p["command"].(string); ok && cmd != "" {
			payload["command"] = truncate(cmd)
		}
		if msg, ok := p["message"].(string); ok && msg != "" {
			payload["preview"] = truncate(msg)
		}
		if errStr, ok := p["error"].(string); ok && errStr != "" {
			payload["error"] = truncate(errStr)
		}
		if cwd, ok := p["cwd"].(string); ok && cwd != "" {
			payload["cwd"] = cwd
		}
		if model, ok := p["model"].(string); ok && model != "" {
			payload["model"] = model
		}
		if inTok, ok := p["input_tokens"]; ok {
			payload["input_tokens"] = inTok
		}
		if outTok, ok := p["output_tokens"]; ok {
			payload["output_tokens"] = outTok
		}
		if info, ok := p["info"].(map[string]interface{}); ok {
			if last, ok := info["last_token_usage"].(map[string]interface{}); ok {
				if inTok, ok := last["input_tokens"]; ok {
					payload["input_tokens"] = inTok
				}
				if outTok, ok := last["output_tokens"]; ok {
					payload["output_tokens"] = outTok
				}
				if cacheTok, ok := last["cached_input_tokens"]; ok {
					payload["cache_read_tokens"] = cacheTok
				}
			}
		}
	}

	ev.Payload = payload
	return ev, true
}

func normalizeClaude(ev events.Event, obj map[string]interface{}) (events.Event, bool) {
	ev.Timestamp = parseTimestamp(obj["timestamp"])
	rawType, _ := obj["type"].(string)
	if rawType == "" {
		rawType = "claude_event"
	}
	ev.Type = rawType

	payload := map[string]interface{}{}
	if msg, ok := obj["message"].(map[string]interface{}); ok {
		if role, ok := msg["role"].(string); ok && role != "" {
			payload["role"] = role
		}
		if model, ok := msg["model"].(string); ok && model != "" {
			payload["model"] = model
		}
		if usage, ok := msg["usage"].(map[string]interface{}); ok {
			if inTok, ok := usage["input_tokens"]; ok {
				payload["input_tokens"] = inTok
			}
			if outTok, ok := usage["output_tokens"]; ok {
				payload["output_tokens"] = outTok
			}
			if cacheTok, ok := usage["cache_read_input_tokens"]; ok {
				payload["cache_read_tokens"] = cacheTok
			}
		}
		if blocks, ok := msg["content"].([]interface{}); ok && len(blocks) > 0 {
			for _, b := range blocks {
				bm, ok := b.(map[string]interface{})
				if !ok {
					continue
				}
				bt, _ := bm["type"].(string)
				if bt == "tool_use" {
					ev.Type = "tool_call"
					if name, ok := bm["name"].(string); ok && name != "" {
						payload["tool"] = name
					}
					if inp, ok := bm["input"].(map[string]interface{}); ok {
						if cmd, ok := inp["command"].(string); ok && cmd != "" {
							payload["command"] = truncate(cmd)
						}
						if fp, ok := inp["file_path"].(string); ok && fp != "" {
							payload["file"] = fp
						}
					}
					break
				}
				if bt == "tool_result" {
					ev.Type = "tool_result"
					if isErr, ok := bm["is_error"].(bool); ok && isErr {
						payload["ok"] = false
					}
					break
				}
				if bt == "text" {
					if txt, ok := bm["text"].(string); ok && txt != "" {
						payload["preview"] = truncate(txt)
					}
				}
			}
		} else if s, ok := msg["content"].(string); ok && s != "" {
			payload["preview"] = truncate(s)
		}
	}

	ev.Payload = payload
	return ev, true
}
