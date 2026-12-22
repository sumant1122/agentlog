package analyzer

import (
	"testing"

	"github.com/agentlog/agentlog/pkg/events"
)

func TestAnalyzeLoopFailureStreakAndHotspots(t *testing.T) {
	evs := []events.Event{
		{Offset: 1, Timestamp: 1000, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1)}},
		{Offset: 2, Timestamp: 2500, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1)}},
		{Offset: 3, Timestamp: 4000, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1)}},
		{Offset: 4, Timestamp: 5000, Producer: "planner", Type: "task_completed", TraceID: "tr-ok", Payload: map[string]interface{}{"file": "README.md"}},
	}

	rep := Analyze("runs", evs)
	if rep.TotalEvents != 4 || rep.TotalTraces != 2 || rep.TotalErrors != 3 {
		t.Fatalf("unexpected totals: %+v", rep)
	}
	if len(rep.Warnings) != 2 {
		t.Fatalf("expected 2 warnings (loop + streak), got %+v", rep.Warnings)
	}
	if rep.Traces[0].TraceID != "tr-loop" {
		t.Fatalf("expected tr-loop prioritized first, got %s", rep.Traces[0].TraceID)
	}
	if rep.Traces[0].DurationMS != 3000 || rep.Traces[0].MaxGapMS != 1500 {
		t.Fatalf("unexpected timing: %+v", rep.Traces[0])
	}
	if len(rep.Hotspots) == 0 || rep.Hotspots[0].Key != "command:go test ./..." || rep.Hotspots[0].Count != 3 {
		t.Fatalf("unexpected hotspots: %+v", rep.Hotspots)
	}
}
