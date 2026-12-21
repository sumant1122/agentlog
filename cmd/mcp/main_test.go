package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/agentlog/agentlog/internal/api"
	"github.com/agentlog/agentlog/internal/broker"
	engine "github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
)

func newMCPTestEnv(t *testing.T) *Handler {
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
	srv := api.NewServer(l, b, tr)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	ts := httptest.NewServer(api.AuthMiddleware("tok", mux))
	t.Cleanup(ts.Close)

	return NewHandler(ts.URL, "tok", ts.Client())
}

func TestMCPInitializeListAndToolsFlow(t *testing.T) {
	h := newMCPTestEnv(t)

	// initialize
	out, ok := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`))
	if !ok || !strings.Contains(string(out), `"protocolVersion"`) {
		t.Fatalf("unexpected initialize response: %s (ok=%v)", out, ok)
	}

	// notification yields no response
	if _, ok := h.HandleLine([]byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)); ok {
		t.Fatal("expected no response for notification")
	}

	// tools/list
	listOut, ok := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`))
	if !ok || !strings.Contains(string(listOut), `"agentlog_publish"`) || !strings.Contains(string(listOut), `"agentlog_claim"`) {
		t.Fatalf("unexpected tools/list: %s", listOut)
	}

	// publish
	pubOut, _ := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agentlog_publish","arguments":{"topic":"tasks","type":"task_created","trace_id":"tr-1","payload":{"step":1}}}}`))
	var pubResp struct {
		Result toolCallResult `json:"result"`
	}
	if err := json.Unmarshal(pubOut, &pubResp); err != nil || pubResp.Result.IsError {
		t.Fatalf("publish failed: %s err=%v", pubOut, err)
	}

	// claim -> ack
	claimOut, _ := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"agentlog_claim","arguments":{"topic":"tasks","group":"workers","lease":"10s"}}}`))
	var claimResp struct {
		Result toolCallResult `json:"result"`
	}
	if err := json.Unmarshal(claimOut, &claimResp); err != nil || claimResp.Result.IsError || !strings.Contains(claimResp.Result.Content[0].Text, `"task_created"`) {
		t.Fatalf("unexpected claim: %s err=%v", claimOut, err)
	}

	ackOut, _ := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"agentlog_ack","arguments":{"topic":"tasks","group":"workers","offset":1}}}`))
	var ackResp struct {
		Result toolCallResult `json:"result"`
	}
	if err := json.Unmarshal(ackOut, &ackResp); err != nil || ackResp.Result.IsError || !strings.Contains(ackResp.Result.Content[0].Text, `"acked"`) {
		t.Fatalf("unexpected ack: %s err=%v", ackOut, err)
	}

	// trace
	traceOut, _ := h.HandleLine([]byte(`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"agentlog_trace","arguments":{"topic":"tasks","trace_id":"tr-1"}}}`))
	var traceResp struct {
		Result toolCallResult `json:"result"`
	}
	if err := json.Unmarshal(traceOut, &traceResp); err != nil || traceResp.Result.IsError || !strings.Contains(traceResp.Result.Content[0].Text, `"tr-1"`) {
		t.Fatalf("unexpected trace: %s err=%v", traceOut, err)
	}
}
