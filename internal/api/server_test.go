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
