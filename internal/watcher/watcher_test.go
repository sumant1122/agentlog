package watcher

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	engine "github.com/agentlog/agentlog/internal/log"
)

func TestNormalizeLineAllAgents(t *testing.T) {
	// Antigravity tool call
	agLine := []byte(`{"type":"PLANNER_RESPONSE","created_at":"2026-12-22T10:00:00Z","step_index":2,"model":"gemini","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test ./..."}}]}`)
	agEv, ok := NormalizeLine("antigravity", "/home/u/.gemini/antigravity/brain/abcdef1234567890/.system_generated/logs/transcript.jsonl", 0, agLine)
	if !ok || agEv.Producer != "antigravity" || agEv.Type != "tool_call" || agEv.TraceID != "ag-abcdef123456" {
		t.Fatalf("unexpected antigravity event: %+v ok=%v", agEv, ok)
	}

	// Claude Code tool_use
	claudeLine := []byte(`{"type":"assistant","sessionId":"sess-999999999999","timestamp":"2026-12-22T10:01:00Z","message":{"role":"assistant","content":[{"type":"tool_use","name":"Bash","input":{"command":"pytest"}}]}}`)
	clEv, ok := NormalizeLine("claude", "/home/u/.claude/projects/repo/session.jsonl", 10, claudeLine)
	if !ok || clEv.Producer != "claude" || clEv.Type != "tool_call" {
		t.Fatalf("unexpected claude event: %+v ok=%v", clEv, ok)
	}

	// Codex function call + noisy record skip
	codexLine := []byte(`{"type":"response_item","timestamp":"2026-12-22T10:02:00Z","payload":{"type":"function_call","name":"shell","command":"ls"}}`)
	cxEv, ok := NormalizeLine("codex", "/home/u/.codex/sessions/rollout.jsonl", 20, codexLine)
	if !ok || cxEv.Producer != "codex" || cxEv.Type != "function_call" {
		t.Fatalf("unexpected codex event: %+v ok=%v", cxEv, ok)
	}
	if _, ok := NormalizeLine("codex", "/home/u/.codex/sessions/rollout.jsonl", 30, []byte(`{"type":"world_state"}`)); ok {
		t.Fatal("expected world_state to be skipped")
	}
}

func TestWatcherBackfillAndLiveTailNoDuplicates(t *testing.T) {
	dir := t.TempDir()
	watchDir := filepath.Join(dir, "sessions")
	if err := os.MkdirAll(watchDir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	sessionFile := filepath.Join(watchDir, "transcript.jsonl")
	initial := `{"type":"USER_INPUT","created_at":"2026-12-22T10:00:00Z","content":"hi"}` + "\n"
	if err := os.WriteFile(sessionFile, []byte(initial), 0644); err != nil {
		t.Fatalf("write initial: %v", err)
	}

	logEngine, err := engine.NewFileEventLog(filepath.Join(dir, "topics"))
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	logEngine.SetSyncWrites(false)
	t.Cleanup(func() { _ = logEngine.Close() })

	b := broker.NewBroker()
	w := New(logEngine, b, Config{
		Topic:         "agents",
		PollInterval:  50 * time.Millisecond,
		BackfillFiles: 1,
		BackfillLines: 10,
		Sources:       []Source{{Producer: "antigravity", Root: watchDir, Suffix: "transcript.jsonl"}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Start(ctx)

	time.Sleep(100 * time.Millisecond)

	// Append a live line while watcher is running.
	f, err := os.OpenFile(sessionFile, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	_, _ = f.WriteString(`{"type":"PLANNER_RESPONSE","created_at":"2026-12-22T10:00:05Z","tool_calls":[{"name":"run_command","args":{"CommandLine":"echo hi"}}]}` + "\n")
	_ = f.Close()

	time.Sleep(150 * time.Millisecond)
	cancel()

	evs, err := logEngine.ReadFrom("agents", 0)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(evs) != 2 {
		t.Fatalf("expected exactly 2 events (1 backfill + 1 live), got %d: %+v", len(evs), evs)
	}
	if evs[1].Type != "tool_call" {
		t.Fatalf("expected second event type tool_call, got %s", evs[1].Type)
	}
}
