package queue

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	engine "github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/pkg/events"
)

func newTestQueue(t *testing.T) (*Manager, *engine.FileEventLog, *offsets.Tracker) {
	t.Helper()
	dir := t.TempDir()
	l, err := engine.NewFileEventLog(filepath.Join(dir, "topics"))
	if err != nil {
		t.Fatalf("NewFileEventLog: %v", err)
	}
	l.SetSyncWrites(false)
	t.Cleanup(func() { _ = l.Close() })

	tr, err := offsets.NewTracker(filepath.Join(dir, "offsets"))
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	b := broker.NewBroker()
	return NewManager(l, b, tr), l, tr
}

func TestClaimAckAndEmpty(t *testing.T) {
	m, l, tr := newTestQueue(t)

	_, _ = l.Append("jobs", events.Event{Type: "run", Payload: "a"})
	_, _ = l.Append("jobs", events.Event{Type: "run", Payload: "b"})

	c1, err := m.Claim("jobs", "workers", 10*time.Second, 2)
	if err != nil || c1 == nil || c1.Event.Offset != 1 || c1.Attempt != 1 {
		t.Fatalf("unexpected claim 1: %+v err=%v", c1, err)
	}
	c2, err := m.Claim("jobs", "workers", 10*time.Second, 2)
	if err != nil || c2 == nil || c2.Event.Offset != 2 {
		t.Fatalf("unexpected claim 2: %+v err=%v", c2, err)
	}
	c3, err := m.Claim("jobs", "workers", 10*time.Second, 2)
	if err != nil || c3 != nil {
		t.Fatalf("expected empty claim, got %+v err=%v", c3, err)
	}

	// Acking offset 2 before offset 1 must not advance committed past 0.
	if err := m.Ack("jobs", "workers", 2); err != nil {
		t.Fatalf("Ack 2: %v", err)
	}
	if off, _ := tr.GetOffset("jobs", "workers"); off != 0 {
		t.Fatalf("expected committed offset 0, got %d", off)
	}

	// Acking offset 1 advances committed offset to 2.
	if err := m.Ack("jobs", "workers", 1); err != nil {
		t.Fatalf("Ack 1: %v", err)
	}
	if off, _ := tr.GetOffset("jobs", "workers"); off != 2 {
		t.Fatalf("expected committed offset 2, got %d", off)
	}
}

func TestNackRetryAndDLQ(t *testing.T) {
	m, l, _ := newTestQueue(t)
	_, _ = l.Append("jobs", events.Event{Type: "flaky", TraceID: "tr-1"})

	c1, err := m.Claim("jobs", "workers", 10*time.Second, 2)
	if err != nil || c1 == nil || c1.Attempt != 1 {
		t.Fatalf("claim 1: %+v err=%v", c1, err)
	}
	n1, err := m.Nack("jobs", "workers", c1.Event.Offset, "temp error")
	if err != nil || n1.Status != "requeued" {
		t.Fatalf("nack 1: %+v err=%v", n1, err)
	}

	c2, err := m.Claim("jobs", "workers", 10*time.Second, 2)
	if err != nil || c2 == nil || c2.Attempt != 2 {
		t.Fatalf("claim 2: %+v err=%v", c2, err)
	}
	n2, err := m.Nack("jobs", "workers", c2.Event.Offset, "fatal error")
	if err != nil || n2.Status != "dead_lettered" || n2.DLQTopic != "jobs.dlq" || n2.DLQOffset != 1 {
		t.Fatalf("nack 2: %+v err=%v", n2, err)
	}

	dlqEvents, err := l.ReadFrom("jobs.dlq", 0)
	if err != nil || len(dlqEvents) != 1 || dlqEvents[0].Type != "dead_letter" {
		t.Fatalf("expected 1 dead_letter event, got %+v err=%v", dlqEvents, err)
	}
}

func TestLeaseExpiryReclaim(t *testing.T) {
	m, l, _ := newTestQueue(t)
	now := time.Unix(1000, 0)
	m.SetNowFunc(func() time.Time { return now })

	_, _ = l.Append("jobs", events.Event{Type: "slow"})
	c1, _ := m.Claim("jobs", "workers", 5*time.Second, 2)
	if c1 == nil || c1.Attempt != 1 {
		t.Fatalf("claim 1: %+v", c1)
	}

	// Before expiry: nothing available.
	if c, _ := m.Claim("jobs", "workers", 5*time.Second, 2); c != nil {
		t.Fatalf("expected nil before expiry, got %+v", c)
	}

	// After expiry: reclaimed with attempt 2.
	now = now.Add(6 * time.Second)
	c2, _ := m.Claim("jobs", "workers", 5*time.Second, 2)
	if c2 == nil || c2.Event.Offset != 1 || c2.Attempt != 2 {
		t.Fatalf("expected reclaimed event with attempt 2, got %+v", c2)
	}
}
