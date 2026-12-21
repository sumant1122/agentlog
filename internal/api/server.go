package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	"github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/pkg/events"
)

const (
	maxBodyBytes          = 10 << 20 // 10 MiB
	defaultKeepaliveEvery = 15 * time.Second
)

type Server struct {
	engine            *log.FileEventLog
	broker            *broker.Broker
	offsets           *offsets.Tracker
	keepaliveInterval time.Duration
}

func NewServer(engine *log.FileEventLog, b *broker.Broker, tracker *offsets.Tracker) *Server {
	return &Server{
		engine:            engine,
		broker:            b,
		offsets:           tracker,
		keepaliveInterval: defaultKeepaliveEvery,
	}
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

	if event.Timestamp == 0 {
		event.Timestamp = time.Now().UnixMilli()
	}

	offset, err := s.engine.Append(topic, event)
	if err != nil {
		http.Error(w, "internal error: "+err.Error(), http.StatusInternalServerError)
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

	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher, _ := w.(http.Flusher)

	err := s.engine.StreamFrom(topic, offset, limit, func(e events.Event) error {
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

	var lastSent int64
	if replay {
		err := s.engine.StreamFrom(topic, startOffset, 0, func(e events.Event) error {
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
			if err := s.engine.StreamFrom(topic, next, 0, func(e events.Event) error {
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
			if e.Offset <= lastSent {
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

func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /topics/{topic}/events", s.HandlePublish)
	mux.HandleFunc("GET /topics/{topic}/replay", s.HandleReplay)
	mux.HandleFunc("GET /topics/{topic}/subscribe", s.HandleSubscribe)
	mux.HandleFunc("GET /topics/{topic}/groups/{group}/offset", s.HandleGetOffset)
	mux.HandleFunc("POST /topics/{topic}/groups/{group}/offset", s.HandleCommitOffset)
}
