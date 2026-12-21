package queue

import (
	"fmt"
	"sync"
	"time"

	"github.com/agentlog/agentlog/internal/broker"
	"github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/pkg/events"
)

const (
	DefaultLease      = 30 * time.Second
	DefaultMaxRetries = 3
)

type ClaimResult struct {
	Event          events.Event `json:"event"`
	Attempt        int          `json:"attempt"`
	LeaseExpiresAt int64        `json:"lease_expires_at"`
}

type NackResult struct {
	Status    string `json:"status"`
	Attempt   int    `json:"attempt"`
	DLQTopic  string `json:"dlq_topic,omitempty"`
	DLQOffset int64  `json:"dlq_offset,omitempty"`
}

type lease struct {
	event      events.Event
	attempt    int
	maxRetries int
	expiresAt  time.Time
}

type groupState struct {
	initialized bool
	nextOffset  int64
	inFlight    map[int64]*lease
	requeue     []*lease
}

type Manager struct {
	mu      sync.Mutex
	engine  *log.FileEventLog
	broker  *broker.Broker
	offsets *offsets.Tracker
	nowFn   func() time.Time
	groups  map[string]*groupState
}

func NewManager(engine *log.FileEventLog, b *broker.Broker, tracker *offsets.Tracker) *Manager {
	return &Manager{
		engine:  engine,
		broker:  b,
		offsets: tracker,
		nowFn:   time.Now,
		groups:  make(map[string]*groupState),
	}
}

func (m *Manager) SetNowFunc(fn func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn != nil {
		m.nowFn = fn
	}
}

func key(topic, group string) string {
	return topic + "/" + group
}

func (m *Manager) getStateLocked(topic, group string) (*groupState, error) {
	k := key(topic, group)
	st, ok := m.groups[k]
	if ok && st.initialized {
		return st, nil
	}
	st = &groupState{
		initialized: true,
		nextOffset:  1,
		inFlight:    make(map[int64]*lease),
	}
	if m.offsets != nil {
		committed, err := m.offsets.GetOffset(topic, group)
		if err != nil {
			return nil, err
		}
		if committed >= 0 {
			st.nextOffset = committed + 1
		}
	}
	m.groups[k] = st
	return st, nil
}

func (m *Manager) reclaimExpiredLocked(topic string, st *groupState, now time.Time) {
	for off, l := range st.inFlight {
		if now.Before(l.expiresAt) {
			continue
		}
		delete(st.inFlight, off)
		if l.attempt >= l.maxRetries {
			_, _, _ = m.deadLetterLocked(topic, l, "lease expired after max retries")
			continue
		}
		st.requeue = append(st.requeue, l)
	}
}

func (m *Manager) deadLetterLocked(topic string, l *lease, reason string) (string, int64, error) {
	dlqTopic := topic + ".dlq"
	dlqEvent := events.Event{
		Timestamp: m.nowFn().UnixMilli(),
		Producer:  "agentlog-dlq",
		Type:      "dead_letter",
		TraceID:   l.event.TraceID,
		ParentID:  l.event.ParentID,
		Payload: map[string]interface{}{
			"original_topic":  topic,
			"original_offset": l.event.Offset,
			"attempts":        l.attempt,
			"reason":          reason,
			"event":           l.event,
		},
	}
	off, err := m.engine.Append(dlqTopic, dlqEvent)
	if err != nil {
		return "", 0, err
	}
	dlqEvent.Offset = off
	if m.broker != nil {
		m.broker.Broadcast(dlqTopic, dlqEvent)
	}
	return dlqTopic, off, nil
}

func (m *Manager) advanceCommittedLocked(topic, group string, st *groupState) error {
	if m.offsets == nil {
		return nil
	}
	minPending := st.nextOffset
	for off := range st.inFlight {
		if off < minPending {
			minPending = off
		}
	}
	for _, l := range st.requeue {
		if l.event.Offset < minPending {
			minPending = l.event.Offset
		}
	}
	committed := minPending - 1
	if committed < 0 {
		committed = 0
	}
	return m.offsets.CommitOffset(topic, group, committed)
}

// Claim returns the next available event for a competing consumer group, or (nil, nil) if empty.
func (m *Manager) Claim(topic, group string, leaseDuration time.Duration, maxRetries int) (*ClaimResult, error) {
	if err := events.ValidateName(topic); err != nil {
		return nil, err
	}
	if err := events.ValidateName(group); err != nil {
		return nil, err
	}
	if leaseDuration <= 0 {
		leaseDuration = DefaultLease
	}
	if maxRetries <= 0 {
		maxRetries = DefaultMaxRetries
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	st, err := m.getStateLocked(topic, group)
	if err != nil {
		return nil, err
	}

	now := m.nowFn()
	m.reclaimExpiredLocked(topic, st, now)

	// Prefer previously nacked/expired retryable messages.
	if len(st.requeue) > 0 {
		l := st.requeue[0]
		st.requeue = st.requeue[1:]
		l.attempt++
		l.maxRetries = maxRetries
		l.expiresAt = now.Add(leaseDuration)
		st.inFlight[l.event.Offset] = l
		return &ClaimResult{
			Event:          l.event,
			Attempt:        l.attempt,
			LeaseExpiresAt: l.expiresAt.UnixMilli(),
		}, nil
	}

	var nextEvent events.Event
	found := false
	err = m.engine.StreamFrom(topic, st.nextOffset, 1, func(e events.Event) error {
		nextEvent = e
		found = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}

	st.nextOffset = nextEvent.Offset + 1
	l := &lease{
		event:      nextEvent,
		attempt:    1,
		maxRetries: maxRetries,
		expiresAt:  now.Add(leaseDuration),
	}
	st.inFlight[nextEvent.Offset] = l

	return &ClaimResult{
		Event:          nextEvent,
		Attempt:        l.attempt,
		LeaseExpiresAt: l.expiresAt.UnixMilli(),
	}, nil
}

// Ack marks an in-flight event as completed and advances the group's committed offset when contiguous.
func (m *Manager) Ack(topic, group string, offset int64) error {
	if err := events.ValidateName(topic); err != nil {
		return err
	}
	if err := events.ValidateName(group); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	st, err := m.getStateLocked(topic, group)
	if err != nil {
		return err
	}
	if _, ok := st.inFlight[offset]; !ok {
		return fmt.Errorf("offset %d is not in flight for group %q", offset, group)
	}
	delete(st.inFlight, offset)
	return m.advanceCommittedLocked(topic, group, st)
}

// Nack releases an in-flight event for retry, or sends it to <topic>.dlq if max retries are reached.
func (m *Manager) Nack(topic, group string, offset int64, reason string) (*NackResult, error) {
	if err := events.ValidateName(topic); err != nil {
		return nil, err
	}
	if err := events.ValidateName(group); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	st, err := m.getStateLocked(topic, group)
	if err != nil {
		return nil, err
	}
	l, ok := st.inFlight[offset]
	if !ok {
		return nil, fmt.Errorf("offset %d is not in flight for group %q", offset, group)
	}
	delete(st.inFlight, offset)

	if l.attempt >= l.maxRetries {
		dlqTopic, dlqOff, err := m.deadLetterLocked(topic, l, reason)
		if err != nil {
			return nil, err
		}
		if err := m.advanceCommittedLocked(topic, group, st); err != nil {
			return nil, err
		}
		return &NackResult{
			Status:    "dead_lettered",
			Attempt:   l.attempt,
			DLQTopic:  dlqTopic,
			DLQOffset: dlqOff,
		}, nil
	}

	st.requeue = append(st.requeue, l)
	return &NackResult{
		Status:  "requeued",
		Attempt: l.attempt,
	}, nil
}
