package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	engine "github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/pkg/events"
)

func newTestServer(t *testing.T) (*Server, *httptest.Server) {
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
	srv := NewServer(l, b, tr)
	srv.SetKeepaliveInterval(100 * time.Millisecond)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return srv, ts
}

func publishEvent(t *testing.T, baseURL, topic string, e events.Event) int64 {
	t.Helper()
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := http.Post(baseURL+"/topics/"+topic+"/events", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}
	var out struct {
		Offset int64 `json:"offset"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out.Offset
}

func TestPublishAndReplayWithLimit(t *testing.T) {
	_, ts := newTestServer(t)

	for i := 1; i <= 4; i++ {
		off := publishEvent(t, ts.URL, "tasks", events.Event{Producer: "p", Type: "t", Payload: i})
		if off != int64(i) {
			t.Fatalf("expected offset %d, got %d", i, off)
		}
	}

	resp, err := http.Get(ts.URL + "/topics/tasks/replay?offset=2&limit=2")
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var got []events.Event
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		var e events.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("unmarshal line: %v", err)
		}
		got = append(got, e)
	}
	if len(got) != 2 || got[0].Offset != 2 || got[1].Offset != 3 {
		t.Fatalf("unexpected replay result: %+v", got)
	}
}

func TestValidationErrors(t *testing.T) {
	_, ts := newTestServer(t)

	// Invalid offset / limit
	for _, path := range []string{
		"/topics/tasks/replay?offset=-1",
		"/topics/tasks/replay?offset=abc",
		"/topics/tasks/replay?limit=-5",
		"/topics/tasks/subscribe?offset=nope",
	} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("GET %s: expected 400, got %d", path, resp.StatusCode)
		}
	}
}

func TestSubscribeReplayThenTailAndLastEventID(t *testing.T) {
	_, ts := newTestServer(t)

	publishEvent(t, ts.URL, "tasks", events.Event{Type: "e1"})
	publishEvent(t, ts.URL, "tasks", events.Event{Type: "e2"})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/topics/tasks/subscribe", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	// Last-Event-ID: 1 should replay starting from offset 2.
	req.Header.Set("Last-Event-ID", "1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	readNextEvent := func() (string, events.Event) {
		var id string
		var data string
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("read SSE: %v", err)
			}
			line = strings.TrimSpace(line)
			if line == "" {
				if data != "" {
					var e events.Event
					if err := json.Unmarshal([]byte(data), &e); err != nil {
						t.Fatalf("unmarshal SSE data %q: %v", data, err)
					}
					return id, e
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			if strings.HasPrefix(line, "id: ") {
				id = strings.TrimPrefix(line, "id: ")
			} else if strings.HasPrefix(line, "data: ") {
				data = strings.TrimPrefix(line, "data: ")
			}
		}
	}

	id1, ev1 := readNextEvent()
	if id1 != "2" || ev1.Offset != 2 || ev1.Type != "e2" {
		t.Fatalf("expected replayed event 2, got id=%q ev=%+v", id1, ev1)
	}

	// Publish live event after replay.
	publishEvent(t, ts.URL, "tasks", events.Event{Type: "e3"})
	id2, ev2 := readNextEvent()
	if id2 != "3" || ev2.Offset != 3 || ev2.Type != "e3" {
		t.Fatalf("expected live event 3, got id=%q ev=%+v", id2, ev2)
	}
}

func TestOffsetEndpoints(t *testing.T) {
	_, ts := newTestServer(t)

	resp, err := http.Get(ts.URL + "/topics/tasks/groups/exec/offset")
	if err != nil {
		t.Fatalf("GET offset: %v", err)
	}
	var got struct {
		Topic  string `json:"topic"`
		Group  string `json:"group"`
		Offset int64  `json:"offset"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&got)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || got.Offset != 0 {
		t.Fatalf("unexpected default offset: status=%d body=%+v", resp.StatusCode, got)
	}

	postResp, err := http.Post(
		ts.URL+"/topics/tasks/groups/exec/offset",
		"application/json",
		strings.NewReader(`{"offset":12}`),
	)
	if err != nil {
		t.Fatalf("POST offset: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on commit, got %d", postResp.StatusCode)
	}

	resp2, err := http.Get(ts.URL + "/topics/tasks/groups/exec/offset")
	if err != nil {
		t.Fatalf("GET offset after commit: %v", err)
	}
	_ = json.NewDecoder(resp2.Body).Decode(&got)
	resp2.Body.Close()
	if got.Offset != 12 {
		t.Fatalf("expected committed offset 12, got %d", got.Offset)
	}
}

func TestTopicsInfoAndLag(t *testing.T) {
	_, ts := newTestServer(t)

	for i := 0; i < 5; i++ {
		publishEvent(t, ts.URL, "tasks", events.Event{Type: "work"})
	}
	resp, err := http.Post(ts.URL+"/topics/tasks/groups/workers/offset", "application/json", strings.NewReader(`{"offset":2}`))
	if err != nil {
		t.Fatalf("commit offset: %v", err)
	}
	resp.Body.Close()

	listResp, err := http.Get(ts.URL + "/topics")
	if err != nil {
		t.Fatalf("GET /topics: %v", err)
	}
	var listOut struct {
		Topics []engine.TopicInfo `json:"topics"`
	}
	_ = json.NewDecoder(listResp.Body).Decode(&listOut)
	listResp.Body.Close()
	if len(listOut.Topics) != 1 || listOut.Topics[0].Name != "tasks" || listOut.Topics[0].LatestOffset != 5 {
		t.Fatalf("unexpected /topics: %+v", listOut)
	}

	infoResp, err := http.Get(ts.URL + "/topics/tasks/info")
	if err != nil {
		t.Fatalf("GET info: %v", err)
	}
	var infoOut struct {
		Name         string `json:"name"`
		LatestOffset int64  `json:"latest_offset"`
		Groups       map[string]struct {
			Offset int64 `json:"offset"`
			Lag    int64 `json:"lag"`
		} `json:"groups"`
	}
	_ = json.NewDecoder(infoResp.Body).Decode(&infoOut)
	infoResp.Body.Close()
	if infoOut.LatestOffset != 5 || infoOut.Groups["workers"].Lag != 3 {
		t.Fatalf("unexpected info: %+v", infoOut)
	}
}

func TestIdempotencyHeaderAndFilteredReplay(t *testing.T) {
	_, ts := newTestServer(t)

	send := func(key, evType, producer, traceID string) (int, int64, string) {
		body, _ := json.Marshal(events.Event{Type: evType, Producer: producer, TraceID: traceID})
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/topics/tasks/events", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer resp.Body.Close()
		var out struct {
			Offset int64  `json:"offset"`
			Status string `json:"status"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out.Offset, out.Status
	}

	c1, o1, s1 := send("k1", "task_created", "planner", "tr-a")
	if c1 != http.StatusCreated || o1 != 1 || s1 != "published" {
		t.Fatalf("first: %d %d %s", c1, o1, s1)
	}
	c2, o2, s2 := send("k1", "task_created", "planner", "tr-a")
	if c2 != http.StatusOK || o2 != 1 || s2 != "duplicate" {
		t.Fatalf("dup: %d %d %s", c2, o2, s2)
	}
	send("", "task_completed", "executor", "tr-a")
	send("", "task_created", "planner", "tr-b")

	resp, err := http.Get(ts.URL + "/topics/tasks/replay?trace_id=tr-a&type=task_completed")
	if err != nil {
		t.Fatalf("replay filtered: %v", err)
	}
	defer resp.Body.Close()
	var got []events.Event
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		var e events.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		got = append(got, e)
	}
	if len(got) != 1 || got[0].Offset != 2 || got[0].Type != "task_completed" {
		t.Fatalf("unexpected filtered replay: %+v", got)
	}
}

func TestAwaitLiveAndTimeout(t *testing.T) {
	_, ts := newTestServer(t)

	// Timeout case.
	timeoutResp, err := http.Get(ts.URL + "/topics/tasks/await?trace_id=none&timeout=100ms")
	if err != nil {
		t.Fatalf("await timeout: %v", err)
	}
	timeoutResp.Body.Close()
	if timeoutResp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", timeoutResp.StatusCode)
	}

	// Live match case.
	done := make(chan events.Event, 1)
	go func() {
		resp, err := http.Get(ts.URL + "/topics/tasks/await?trace_id=tr-live&type=done&timeout=2s")
		if err != nil {
			t.Errorf("await live: %v", err)
			return
		}
		defer resp.Body.Close()
		var e events.Event
		if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
			t.Errorf("decode await: %v", err)
			return
		}
		done <- e
	}()

	time.Sleep(50 * time.Millisecond)
	publishEvent(t, ts.URL, "tasks", events.Event{Type: "progress", TraceID: "tr-live"})
	publishEvent(t, ts.URL, "tasks", events.Event{Type: "done", TraceID: "tr-live", Payload: "ok"})

	select {
	case ev := <-done:
		if ev.Type != "done" || ev.TraceID != "tr-live" {
			t.Fatalf("unexpected awaited event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for live await goroutine")
	}
}

func TestAuthMiddlewareAndHealthz(t *testing.T) {
	srv, _ := newTestServer(t)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	ts := httptest.NewServer(AuthMiddleware("secret-token", mux))
	t.Cleanup(ts.Close)

	// /healthz is unauthenticated.
	hz, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	hz.Body.Close()
	if hz.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", hz.StatusCode)
	}

	// /ui is unauthenticated so browsers can enter a bearer token interactively.
	uiResp, err := http.Get(ts.URL + "/ui")
	if err != nil {
		t.Fatalf("GET /ui: %v", err)
	}
	uiResp.Body.Close()
	if uiResp.StatusCode != http.StatusOK || !strings.Contains(uiResp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("expected 200 text/html on /ui, got %d %q", uiResp.StatusCode, uiResp.Header.Get("Content-Type"))
	}

	// Protected endpoint without token -> 401.
	unauth, err := http.Get(ts.URL + "/topics")
	if err != nil {
		t.Fatalf("unauth /topics: %v", err)
	}
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", unauth.StatusCode)
	}

	// With valid Bearer token -> 200.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/topics", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	authed, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("authed /topics: %v", err)
	}
	authed.Body.Close()
	if authed.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid token, got %d", authed.StatusCode)
	}
}

func TestQueueEndpointsClaimAckNackDLQ(t *testing.T) {
	_, ts := newTestServer(t)

	publishEvent(t, ts.URL, "jobs", events.Event{Type: "work"})

	claim := func() (int, int64, int) {
		resp, err := http.Post(
			ts.URL+"/topics/jobs/groups/workers/claim",
			"application/json",
			strings.NewReader(`{"lease":"10s","max_retries":2}`),
		)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNoContent {
			return resp.StatusCode, 0, 0
		}
		var out struct {
			Event   events.Event `json:"event"`
			Attempt int          `json:"attempt"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out.Event.Offset, out.Attempt
	}

	st, off, att := claim()
	if st != http.StatusOK || off != 1 || att != 1 {
		t.Fatalf("claim 1: status=%d off=%d att=%d", st, off, att)
	}

	// Nack once -> requeued.
	n1, err := http.Post(ts.URL+"/topics/jobs/groups/workers/nack", "application/json", strings.NewReader(`{"offset":1,"reason":"retry"}`))
	if err != nil {
		t.Fatalf("nack 1: %v", err)
	}
	n1.Body.Close()
	if n1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on nack 1, got %d", n1.StatusCode)
	}

	// Claim again -> attempt 2, then nack -> dead_lettered.
	st2, off2, att2 := claim()
	if st2 != http.StatusOK || off2 != 1 || att2 != 2 {
		t.Fatalf("claim 2: status=%d off=%d att=%d", st2, off2, att2)
	}
	n2, err := http.Post(ts.URL+"/topics/jobs/groups/workers/nack", "application/json", strings.NewReader(`{"offset":1,"reason":"boom"}`))
	if err != nil {
		t.Fatalf("nack 2: %v", err)
	}
	var nackOut struct {
		Status   string `json:"status"`
		DLQTopic string `json:"dlq_topic"`
	}
	_ = json.NewDecoder(n2.Body).Decode(&nackOut)
	n2.Body.Close()
	if nackOut.Status != "dead_lettered" || nackOut.DLQTopic != "jobs.dlq" {
		t.Fatalf("unexpected nack 2: %+v", nackOut)
	}

	// Queue is now empty -> 204.
	if st3, _, _ := claim(); st3 != http.StatusNoContent {
		t.Fatalf("expected 204 when empty, got %d", st3)
	}
}

func TestAnalyzeEndpointDetectsLoop(t *testing.T) {
	_, ts := newTestServer(t)

	for i := 0; i < 3; i++ {
		publishEvent(t, ts.URL, "runs", events.Event{
			Producer: "coder",
			Type:     "run_failed",
			TraceID:  "tr-spin",
			Payload:  map[string]interface{}{"command": "go test ./...", "exit_code": 1},
		})
	}

	resp, err := http.Get(ts.URL + "/topics/runs/analyze")
	if err != nil {
		t.Fatalf("GET /analyze: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var rep struct {
		TotalEvents int `json:"total_events"`
		TotalErrors int `json:"total_errors"`
		Warnings    []struct {
			Kind string `json:"kind"`
		} `json:"warnings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		t.Fatalf("decode analyze: %v", err)
	}
	if rep.TotalEvents != 3 || rep.TotalErrors != 3 || len(rep.Warnings) < 1 {
		t.Fatalf("unexpected analyze report: %+v", rep)
	}
}

func TestDeleteEventsEndpoint(t *testing.T) {
	_, ts := newTestServer(t)

	publishEvent(t, ts.URL, "agents", events.Event{Producer: "codex", Type: "step"})
	publishEvent(t, ts.URL, "agents", events.Event{Producer: "claude", Type: "step"})

	req, _ := http.NewRequest(http.MethodDelete, ts.URL+"/topics/agents/events?producer=codex", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var out struct {
		Removed int `json:"removed"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Removed != 1 {
		t.Fatalf("expected removed=1, got %d", out.Removed)
	}
}
