package offsets

import (
	"testing"
)

func TestTrackerPerTopicAndGroup(t *testing.T) {
	tr, err := NewTracker(t.TempDir())
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}

	off, err := tr.GetOffset("tasks", "worker-a")
	if err != nil || off != 0 {
		t.Fatalf("expected default 0, got %d (err=%v)", off, err)
	}

	if err := tr.CommitOffset("tasks", "worker-a", 7); err != nil {
		t.Fatalf("CommitOffset tasks: %v", err)
	}
	if err := tr.CommitOffset("events", "worker-a", 42); err != nil {
		t.Fatalf("CommitOffset events: %v", err)
	}

	gotTasks, err := tr.GetOffset("tasks", "worker-a")
	if err != nil || gotTasks != 7 {
		t.Fatalf("expected 7, got %d (err=%v)", gotTasks, err)
	}
	gotEvents, err := tr.GetOffset("events", "worker-a")
	if err != nil || gotEvents != 42 {
		t.Fatalf("expected 42, got %d (err=%v)", gotEvents, err)
	}
}

func TestTrackerValidation(t *testing.T) {
	tr, err := NewTracker(t.TempDir())
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}

	if err := tr.CommitOffset("../bad", "g", 1); err == nil {
		t.Fatal("expected error for invalid topic")
	}
	if err := tr.CommitOffset("tasks", "../bad", 1); err == nil {
		t.Fatal("expected error for invalid group")
	}
	if err := tr.CommitOffset("tasks", "g", -1); err == nil {
		t.Fatal("expected error for negative offset")
	}
}

func TestListGroups(t *testing.T) {
	tr, err := NewTracker(t.TempDir())
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}

	if err := tr.CommitOffset("tasks", "g1", 3); err != nil {
		t.Fatalf("CommitOffset g1: %v", err)
	}
	if err := tr.CommitOffset("tasks", "g2", 9); err != nil {
		t.Fatalf("CommitOffset g2: %v", err)
	}

	groups, err := tr.ListGroups("tasks")
	if err != nil {
		t.Fatalf("ListGroups: %v", err)
	}
	if len(groups) != 2 || groups["g1"] != 3 || groups["g2"] != 9 {
		t.Fatalf("unexpected groups: %+v", groups)
	}
}
