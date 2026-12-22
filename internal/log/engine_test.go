package log

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/agentlog/agentlog/pkg/events"
)

func TestAppendAndReadFrom(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	for i := 1; i <= 5; i++ {
		off, err := l.Append("tasks", events.Event{
			Producer: "planner",
			Type:     "task_created",
			Payload:  map[string]int{"i": i},
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if off != int64(i) {
			t.Fatalf("expected offset %d, got %d", i, off)
		}
	}

	got, err := l.ReadFrom("tasks", 3)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(got) != 3 || got[0].Offset != 3 || got[2].Offset != 5 {
		t.Fatalf("unexpected events: %+v", got)
	}

	// Reopen and verify offset persistence.
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("reopen NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l2.Close() })

	off, err := l2.Append("tasks", events.Event{Type: "after_restart"})
	if err != nil {
		t.Fatalf("Append after restart: %v", err)
	}
	if off != 6 {
		t.Fatalf("expected offset 6 after restart, got %d", off)
	}
}

func TestLargePayloadOver64KB(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	large := strings.Repeat("x", 128*1024)
	off, err := l.Append("big", events.Event{
		Type:    "tool_output",
		Payload: large,
	})
	if err != nil {
		t.Fatalf("Append large: %v", err)
	}
	if off != 1 {
		t.Fatalf("expected offset 1, got %d", off)
	}

	got, err := l.ReadFrom("big", 0)
	if err != nil {
		t.Fatalf("ReadFrom large: %v", err)
	}
	if len(got) != 1 || got[0].Payload != large {
		t.Fatalf("large payload mismatch: len(got)=%d", len(got))
	}

	// Reopen to confirm currentOffset also handles >64KB lines.
	l2, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = l2.Close() })

	off2, err := l2.Append("big", events.Event{Type: "next"})
	if err != nil {
		t.Fatalf("Append next: %v", err)
	}
	if off2 != 2 {
		t.Fatalf("expected offset 2, got %d", off2)
	}
}

func TestStreamFromLimitAndNoTrailingNewline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tasks.jsonl")
	raw := `{"offset":1,"type":"a"}` + "\n" + `{"offset":2,"type":"b"}` + "\n" + `{"offset":3,"type":"c"}`
	if err := os.WriteFile(path, []byte(raw), 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	var got []int64
	if err := l.StreamFrom("tasks", 1, 2, func(e events.Event) error {
		got = append(got, e.Offset)
		return nil
	}); err != nil {
		t.Fatalf("StreamFrom: %v", err)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("unexpected offsets: %v", got)
	}
}

func TestInvalidTopicRejected(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	badNames := []string{"", ".", "..", "../escape", "a/b", "bad topic"}
	for _, name := range badNames {
		if _, err := l.Append(name, events.Event{Type: "x"}); err == nil {
			t.Errorf("expected error for Append(%q)", name)
		}
		if _, err := l.ReadFrom(name, 0); err == nil {
			t.Errorf("expected error for ReadFrom(%q)", name)
		}
	}
}

func TestIdempotencyAndTopicListing(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	off1, dup1, err := l.AppendWithStatus("tasks", events.Event{
		Type:           "create",
		IdempotencyKey: "req-1",
		TraceID:        "tr-1",
		ParentID:       "root",
	})
	if err != nil || dup1 || off1 != 1 {
		t.Fatalf("first append: off=%d dup=%v err=%v", off1, dup1, err)
	}

	off2, dup2, err := l.AppendWithStatus("tasks", events.Event{
		Type:           "create",
		IdempotencyKey: "req-1",
	})
	if err != nil || !dup2 || off2 != 1 {
		t.Fatalf("duplicate append: off=%d dup=%v err=%v", off2, dup2, err)
	}

	if _, err := l.Append("events", events.Event{Type: "ping"}); err != nil {
		t.Fatalf("append events: %v", err)
	}

	// Reopen and confirm idempotency persists across restarts.
	_ = l.Close()
	l2, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = l2.Close() })

	off3, dup3, err := l2.AppendWithStatus("tasks", events.Event{
		Type:           "create",
		IdempotencyKey: "req-1",
	})
	if err != nil || !dup3 || off3 != 1 {
		t.Fatalf("duplicate after restart: off=%d dup=%v err=%v", off3, dup3, err)
	}

	topics, err := l2.ListTopics()
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(topics) != 2 || topics[0].Name != "events" || topics[1].Name != "tasks" {
		t.Fatalf("unexpected topics: %+v", topics)
	}
	if topics[1].LatestOffset != 1 || topics[1].SizeBytes == 0 {
		t.Fatalf("unexpected tasks info: %+v", topics[1])
	}
}

func TestSparseOffsetIndexSeek(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	l.SetSyncWrites(false)
	t.Cleanup(func() { _ = l.Close() })

	const total = 200
	for i := 1; i <= total; i++ {
		if _, err := l.Append("indexed", events.Event{Type: "item", Payload: i}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	if gotIdx := l.IndexLen("indexed"); gotIdx < 3 {
		t.Fatalf("expected >= 3 sparse index entries for %d events, got %d", total, gotIdx)
	}

	got, err := l.ReadFrom("indexed", 195)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(got) != 6 || got[0].Offset != 195 || got[5].Offset != 200 {
		t.Fatalf("unexpected tail events after seek: %+v", got)
	}

	// Reopen to confirm hydration rebuilds the sparse index accurately.
	_ = l.Close()
	l2, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = l2.Close() })

	if _, err := l2.GetTopicInfo("indexed"); err != nil {
		t.Fatalf("GetTopicInfo: %v", err)
	}
	if gotIdx := l2.IndexLen("indexed"); gotIdx < 3 {
		t.Fatalf("expected hydrated index entries >= 3, got %d", gotIdx)
	}
	got2, err := l2.ReadFrom("indexed", 130)
	if err != nil {
		t.Fatalf("ReadFrom after reopen: %v", err)
	}
	if len(got2) != 71 || got2[0].Offset != 130 || got2[len(got2)-1].Offset != 200 {
		t.Fatalf("unexpected events after reopen seek: len=%d first=%d last=%d", len(got2), got2[0].Offset, got2[len(got2)-1].Offset)
	}
}

func TestDeleteByProducer(t *testing.T) {
	dir := t.TempDir()
	l, err := NewFileEventLog(dir)
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	l.SetSyncWrites(false)
	t.Cleanup(func() { _ = l.Close() })

	_, _ = l.Append("agents", events.Event{Producer: "codex", Type: "a"})
	_, _ = l.Append("agents", events.Event{Producer: "antigravity", Type: "b"})
	_, _ = l.Append("agents", events.Event{Producer: "codex", Type: "c"})

	removed, err := l.DeleteByProducer("agents", "codex")
	if err != nil || removed != 2 {
		t.Fatalf("expected removed=2, got %d err=%v", removed, err)
	}

	remaining, err := l.ReadFrom("agents", 0)
	if err != nil || len(remaining) != 1 || remaining[0].Producer != "antigravity" {
		t.Fatalf("unexpected remaining events: %+v err=%v", remaining, err)
	}

	// Next append continues monotonically past the highest surviving offset.
	nextOff, err := l.Append("agents", events.Event{Producer: "claude", Type: "d"})
	if err != nil || nextOff != 3 {
		t.Fatalf("expected next offset 3, got %d err=%v", nextOff, err)
	}
}
