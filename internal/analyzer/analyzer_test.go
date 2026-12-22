package analyzer

import (
	"testing"

	"github.com/agentlog/agentlog/pkg/events"
)

func TestAnalyzeLoopFailureStreakTokensAndScoreboard(t *testing.T) {
	evs := []events.Event{
		{Offset: 1, Timestamp: 1000, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1), "input_tokens": float64(1000), "output_tokens": float64(200), "model": "claude-sonnet"}},
		{Offset: 2, Timestamp: 2500, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1), "input_tokens": float64(1000), "output_tokens": float64(200), "model": "claude-sonnet"}},
		{Offset: 3, Timestamp: 4000, Producer: "coder", Type: "run_failed", TraceID: "tr-loop", Payload: map[string]interface{}{"command": "go test ./...", "exit_code": float64(1), "input_tokens": float64(1000), "output_tokens": float64(200), "model": "claude-sonnet"}},
		{Offset: 4, Timestamp: 5000, Producer: "planner", Type: "task_completed", TraceID: "tr-ok", Payload: map[string]interface{}{"file": "README.md", "input_tokens": float64(500), "output_tokens": float64(100), "model": "gemini-flash"}},
	}

	rep := Analyze("runs", evs)
	if rep.TotalEvents != 4 || rep.TotalTraces != 2 || rep.TotalErrors != 3 {
		t.Fatalf("unexpected totals: %+v", rep)
	}
	if rep.TotalTokens != 4200 || rep.WastedTokens != 3600 || rep.EstimatedCostUSD <= 0 {
		t.Fatalf("unexpected tokens/cost: total=%d wasted=%d cost=%f", rep.TotalTokens, rep.WastedTokens, rep.EstimatedCostUSD)
	}
	if len(rep.Warnings) != 2 {
		t.Fatalf("expected 2 warnings (loop + streak), got %+v", rep.Warnings)
	}
	if rep.Traces[0].TraceID != "tr-loop" || rep.Traces[0].HealthScore >= rep.Traces[1].HealthScore {
		t.Fatalf("expected tr-loop first with lower health score: %+v", rep.Traces)
	}
	if rep.Traces[0].DurationMS != 3000 || rep.Traces[0].MaxGapMS != 1500 {
		t.Fatalf("unexpected timing: %+v", rep.Traces[0])
	}
	if len(rep.AgentScoreboard) != 2 || rep.AgentScoreboard[0].Agent != "coder" {
		t.Fatalf("unexpected scoreboard: %+v", rep.AgentScoreboard)
	}
	if rep.ActionMix.Run != 3 {
		t.Fatalf("expected 3 run actions, got %+v", rep.ActionMix)
	}
	if len(rep.TaskCategories) == 0 || rep.Traces[0].Category == "" {
		t.Fatalf("expected task categories, got %+v", rep.TaskCategories)
	}
	if len(rep.ModelBreakdown) != 2 || rep.ModelBreakdown[0].Model != "claude-sonnet" {
		t.Fatalf("unexpected model breakdown: %+v", rep.ModelBreakdown)
	}
}

func TestFileThrashingWarning(t *testing.T) {
	evs := []events.Event{
		{Offset: 1, Producer: "claude", Type: "tool_call", TraceID: "t1", Payload: map[string]interface{}{"tool": "Edit", "file": "app.go"}},
		{Offset: 2, Producer: "claude", Type: "tool_call", TraceID: "t1", Payload: map[string]interface{}{"tool": "Edit", "file": "app.go"}},
		{Offset: 3, Producer: "claude", Type: "tool_call", TraceID: "t1", Payload: map[string]interface{}{"tool": "Edit", "file": "app.go"}},
	}
	rep := Analyze("agents", evs)
	found := false
	for _, w := range rep.Warnings {
		if w.Kind == "file_thrashing" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected file_thrashing warning, got %+v", rep.Warnings)
	}
}
