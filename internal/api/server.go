package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/agentlog/agentlog/internal/analyzer"
	"github.com/agentlog/agentlog/internal/broker"
	"github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/internal/queue"
	"github.com/agentlog/agentlog/pkg/events"
)

const (
	maxBodyBytes          = 10 << 20 // 10 MiB
	defaultKeepaliveEvery = 15 * time.Second
	defaultAwaitTimeout   = 30 * time.Second
	maxAwaitTimeout       = 5 * time.Minute
)

var errFound = errors.New("event found")

func parseFilter(r *http.Request) events.Filter {
	q := r.URL.Query()
	return events.Filter{
		Type:     q.Get("type"),
		Producer: q.Get("producer"),
		TraceID:  q.Get("trace_id"),
	}
}

type Server struct {
	engine            *log.FileEventLog
	broker            *broker.Broker
	offsets           *offsets.Tracker
	queue             *queue.Manager
	keepaliveInterval time.Duration
}

func NewServer(engine *log.FileEventLog, b *broker.Broker, tracker *offsets.Tracker) *Server {
	return &Server{
		engine:            engine,
		broker:            b,
		offsets:           tracker,
		queue:             queue.NewManager(engine, b, tracker),
		keepaliveInterval: defaultKeepaliveEvery,
	}
}

func (s *Server) Queue() *queue.Manager {
	return s.queue
}

// AuthMiddleware enforces Bearer token auth when token is non-empty.
// GET /healthz and the embedded Web UI (/ and /ui) are exempt so browsers
// can load the page and enter a token interactively.
func AuthMiddleware(token string, next http.Handler) http.Handler {
	if token == "" {
		return next
	}
	expected := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/", "/ui", "/ui/":
			next.ServeHTTP(w, r)
			return
		}
		got := []byte(r.Header.Get("Authorization"))
		if subtle.ConstantTimeCompare(got, expected) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="agentlog"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) HandleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) SetKeepaliveInterval(d time.Duration) {
	if d > 0 {
		s.keepaliveInterval = d
	}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) HandlePublish(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var event events.Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	if event.IdempotencyKey == "" {
		event.IdempotencyKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}

	if event.Timestamp == 0 {
		event.Timestamp = time.Now().UnixMilli()
	}

	offset, deduplicated, err := s.engine.AppendWithStatus(topic, event)
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if deduplicated {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"offset": offset,
			"status": "duplicate",
		})
		return
	}

	event.Offset = offset

	// Broadcast to active subscribers
	s.broker.Broadcast(topic, event)

	writeJSON(w, http.StatusCreated, map[string]interface{}{
		"offset":    offset,
		"timestamp": event.Timestamp,
		"status":    "published",
	})
}

func (s *Server) HandleReplay(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var offset int64
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		parsed, err := strconv.ParseInt(offsetStr, 10, 64)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid offset: must be a non-negative integer", http.StatusBadRequest)
			return
		}
		offset = parsed
	}

	var limit int
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		parsed, err := strconv.Atoi(limitStr)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid limit: must be a non-negative integer", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	filter := parseFilter(r)

	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher, _ := w.(http.Flusher)

	err := s.engine.StreamFromFiltered(topic, offset, limit, filter, func(e events.Event) error {
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
		if _, err := w.Write([]byte("\n")); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}
}

func parseStartOffset(r *http.Request) (startOffset int64, replay bool, err error) {
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		parsed, parseErr := strconv.ParseInt(offsetStr, 10, 64)
		if parseErr != nil || parsed < 0 {
			return 0, false, fmt.Errorf("invalid offset: must be a non-negative integer")
		}
		return parsed, true, nil
	}
	if lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); lastID != "" {
		parsed, parseErr := strconv.ParseInt(lastID, 10, 64)
		if parseErr != nil || parsed < 0 {
			return 0, false, fmt.Errorf("invalid Last-Event-ID header")
		}
		return parsed + 1, true, nil
	}
	return 0, false, nil
}

func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, e events.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", e.Offset, data); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func (s *Server) HandleSubscribe(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	startOffset, replay, err := parseStartOffset(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Subscribe before replaying so no event published during replay is lost.
	sub := s.broker.Subscribe(topic)
	defer s.broker.Unsubscribe(topic, sub)

	if _, err := fmt.Fprintf(w, ": connected to topic %s\n\n", topic); err != nil {
		return
	}
	flusher.Flush()

	filter := parseFilter(r)

	var lastSent int64
	if replay {
		err := s.engine.StreamFromFiltered(topic, startOffset, 0, filter, func(e events.Event) error {
			if err := writeSSEEvent(w, flusher, e); err != nil {
				return err
			}
			lastSent = e.Offset
			return nil
		})
		if err != nil {
			return
		}
	}

	ticker := time.NewTicker(s.keepaliveInterval)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.Lagged:
			// Catch up from durable log starting right after the last delivered event.
			next := lastSent + 1
			if replay && startOffset > next {
				next = startOffset
			}
			if err := s.engine.StreamFromFiltered(topic, next, 0, filter, func(e events.Event) error {
				if e.Offset <= lastSent {
					return nil
				}
				if err := writeSSEEvent(w, flusher, e); err != nil {
					return err
				}
				lastSent = e.Offset
				return nil
			}); err != nil {
				return
			}
		case e := <-sub.Events:
			if e.Offset <= lastSent || !filter.Matches(e) {
				continue
			}
			if err := writeSSEEvent(w, flusher, e); err != nil {
				return
			}
			lastSent = e.Offset
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *Server) HandleListTopics(w http.ResponseWriter, r *http.Request) {
	topics, err := s.engine.ListTopics()
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"topics": topics,
	})
}

func (s *Server) HandleTopicInfo(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	info, err := s.engine.GetTopicInfo(topic)
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	type groupInfo struct {
		Offset int64 `json:"offset"`
		Lag    int64 `json:"lag"`
	}
	groups := make(map[string]groupInfo)
	if s.offsets != nil {
		committed, err := s.offsets.ListGroups(topic)
		if err != nil {
			http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		for g, off := range committed {
			lag := info.LatestOffset - off
			if lag < 0 {
				lag = 0
			}
			groups[g] = groupInfo{Offset: off, Lag: lag}
		}
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"name":          info.Name,
		"latest_offset": info.LatestOffset,
		"size_bytes":    info.SizeBytes,
		"groups":        groups,
	})
}

func (s *Server) HandleAwait(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var startOffset int64
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		parsed, err := strconv.ParseInt(offsetStr, 10, 64)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid offset: must be a non-negative integer", http.StatusBadRequest)
			return
		}
		startOffset = parsed
	}

	timeout := defaultAwaitTimeout
	if timeoutStr := r.URL.Query().Get("timeout"); timeoutStr != "" {
		parsed, err := time.ParseDuration(timeoutStr)
		if err != nil || parsed <= 0 {
			http.Error(w, "invalid timeout: must be a positive duration (e.g. 30s)", http.StatusBadRequest)
			return
		}
		if parsed > maxAwaitTimeout {
			parsed = maxAwaitTimeout
		}
		timeout = parsed
	}

	filter := parseFilter(r)

	// Subscribe first so no matching event published during the history scan is missed.
	sub := s.broker.Subscribe(topic)
	defer s.broker.Unsubscribe(topic, sub)

	var matched events.Event
	err := s.engine.StreamFromFiltered(topic, startOffset, 1, filter, func(e events.Event) error {
		matched = e
		return errFound
	})
	if errors.Is(err, errFound) {
		writeJSON(w, http.StatusOK, matched)
		return
	}
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				http.Error(w, "timeout waiting for matching event", http.StatusRequestTimeout)
				return
			}
			return
		case <-sub.Lagged:
			err := s.engine.StreamFromFiltered(topic, startOffset, 1, filter, func(e events.Event) error {
				matched = e
				return errFound
			})
			if errors.Is(err, errFound) {
				writeJSON(w, http.StatusOK, matched)
				return
			}
			if err != nil {
				http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
				return
			}
		case e := <-sub.Events:
			if e.Offset >= startOffset && filter.Matches(e) {
				writeJSON(w, http.StatusOK, e)
				return
			}
		}
	}
}

func (s *Server) HandleGetOffset(w http.ResponseWriter, r *http.Request) {
	if s.offsets == nil {
		http.Error(w, "offsets tracker not configured", http.StatusNotImplemented)
		return
	}
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := events.ValidateName(group); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	offset, err := s.offsets.GetOffset(topic, group)
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"topic":  topic,
		"group":  group,
		"offset": offset,
	})
}

func (s *Server) HandleCommitOffset(w http.ResponseWriter, r *http.Request) {
	if s.offsets == nil {
		http.Error(w, "offsets tracker not configured", http.StatusNotImplemented)
		return
	}
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := events.ValidateName(group); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var req struct {
		Offset *int64 `json:"offset"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Offset == nil {
		http.Error(w, "invalid json: expected {\"offset\": <non-negative integer>}", http.StatusBadRequest)
		return
	}
	if *req.Offset < 0 {
		http.Error(w, "invalid offset: must be a non-negative integer", http.StatusBadRequest)
		return
	}

	if err := s.offsets.CommitOffset(topic, group, *req.Offset); err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"topic":  topic,
		"group":  group,
		"offset": *req.Offset,
		"status": "committed",
	})
}

func (s *Server) HandleClaim(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")

	var req struct {
		Lease      string `json:"lease"`
		MaxRetries int    `json:"max_retries"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
	}

	leaseDur := queue.DefaultLease
	if req.Lease != "" {
		parsed, err := time.ParseDuration(req.Lease)
		if err != nil || parsed <= 0 {
			http.Error(w, "invalid lease duration", http.StatusBadRequest)
			return
		}
		leaseDur = parsed
	}

	res, err := s.queue.Claim(topic, group, leaseDur, req.MaxRetries)
	if err != nil {
		if err := events.ValidateName(topic); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := events.ValidateName(group); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if res == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) HandleAck(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")

	var req struct {
		Offset *int64 `json:"offset"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Offset == nil {
		http.Error(w, "invalid json: expected {\"offset\": <integer>}", http.StatusBadRequest)
		return
	}
	if err := s.queue.Ack(topic, group, *req.Offset); err != nil {
		if strings.Contains(err.Error(), "not in flight") {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"topic":  topic,
		"group":  group,
		"offset": *req.Offset,
		"status": "acked",
	})
}

func (s *Server) HandleNack(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")

	var req struct {
		Offset *int64 `json:"offset"`
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Offset == nil {
		http.Error(w, "invalid json: expected {\"offset\": <integer>, \"reason\": \"...\"}", http.StatusBadRequest)
		return
	}
	res, err := s.queue.Nack(topic, group, *req.Offset, req.Reason)
	if err != nil {
		if strings.Contains(err.Error(), "not in flight") {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) HandleAnalyze(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	filter := parseFilter(r)
	var list []events.Event
	err := s.engine.StreamFromFiltered(topic, 0, 0, filter, func(e events.Event) error {
		list = append(list, e)
		return nil
	})
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, analyzer.Analyze(topic, list))
}

func (s *Server) HandleDeleteEvents(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if err := events.ValidateName(topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	producer := r.URL.Query().Get("producer")
	removed, err := s.engine.DeleteByProducer(topic, producer)
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"topic":    topic,
		"producer": producer,
		"removed":  removed,
		"status":   "deleted",
	})
}

func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui", http.StatusFound)
	})
	mux.HandleFunc("GET /ui", s.HandleUI)
	mux.HandleFunc("GET /healthz", s.HandleHealthz)
	mux.HandleFunc("GET /topics", s.HandleListTopics)
	mux.HandleFunc("GET /topics/{topic}/info", s.HandleTopicInfo)
	mux.HandleFunc("GET /topics/{topic}/analyze", s.HandleAnalyze)
	mux.HandleFunc("POST /topics/{topic}/events", s.HandlePublish)
	mux.HandleFunc("DELETE /topics/{topic}/events", s.HandleDeleteEvents)
	mux.HandleFunc("GET /topics/{topic}/replay", s.HandleReplay)
	mux.HandleFunc("GET /topics/{topic}/subscribe", s.HandleSubscribe)
	mux.HandleFunc("GET /topics/{topic}/await", s.HandleAwait)
	mux.HandleFunc("GET /topics/{topic}/groups/{group}/offset", s.HandleGetOffset)
	mux.HandleFunc("POST /topics/{topic}/groups/{group}/offset", s.HandleCommitOffset)
	mux.HandleFunc("POST /topics/{topic}/groups/{group}/claim", s.HandleClaim)
	mux.HandleFunc("POST /topics/{topic}/groups/{group}/ack", s.HandleAck)
	mux.HandleFunc("POST /topics/{topic}/groups/{group}/nack", s.HandleNack)
}
