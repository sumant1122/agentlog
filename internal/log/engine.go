package log

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/agentlog/agentlog/pkg/events"
)

type TopicInfo struct {
	Name         string `json:"name"`
	LatestOffset int64  `json:"latest_offset"`
	SizeBytes    int64  `json:"size_bytes"`
}

type EventLog interface {
	Append(topic string, event events.Event) (int64, error)
	ReadFrom(topic string, offset int64) ([]events.Event, error)
	StreamFrom(topic string, offset int64, limit int, fn func(events.Event) error) error
	Close() error
}

type FileEventLog struct {
	dir string
	mu  sync.Mutex
	// Cache of offsets for fast append
	offsets map[string]int64
	// Cache of idempotency keys -> assigned offset per topic
	idempotency map[string]map[string]int64
	// Open append file handles per topic
	writers map[string]*os.File
	// RWMutex per topic to allow concurrent reads vs appends
	topicLocks map[string]*sync.RWMutex
	syncWrites bool
}

func NewFileEventLog(dir string) (*FileEventLog, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	return &FileEventLog{
		dir:         dir,
		offsets:     make(map[string]int64),
		idempotency: make(map[string]map[string]int64),
		writers:     make(map[string]*os.File),
		topicLocks:  make(map[string]*sync.RWMutex),
		syncWrites:  true,
	}, nil
}

// SetSyncWrites controls whether each Append calls fsync on the topic log file.
func (l *FileEventLog) SetSyncWrites(enabled bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.syncWrites = enabled
}

func (l *FileEventLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	var firstErr error
	for topic, f := range l.writers {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(l.writers, topic)
	}
	return firstErr
}

func (l *FileEventLog) getLock(topic string) *sync.RWMutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lock, exists := l.topicLocks[topic]; exists {
		return lock
	}
	lock := &sync.RWMutex{}
	l.topicLocks[topic] = lock
	return lock
}

func (l *FileEventLog) filePath(topic string) string {
	return filepath.Join(l.dir, fmt.Sprintf("%s.jsonl", topic))
}

func (l *FileEventLog) getWriter(topic string) (*os.File, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if f, exists := l.writers[topic]; exists {
		return f, nil
	}
	f, err := os.OpenFile(l.filePath(topic), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	l.writers[topic] = f
	return f, nil
}

func forEachJSONLLine(r io.Reader, fn func(line []byte) (stop bool, err error)) error {
	reader := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			stop, cbErr := fn(trimmed)
			if cbErr != nil {
				return cbErr
			}
			if stop {
				return nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (l *FileEventLog) hydrateTopicLocked(topic string) (int64, map[string]int64, error) {
	l.mu.Lock()
	offset, hasOffset := l.offsets[topic]
	keys, hasKeys := l.idempotency[topic]
	l.mu.Unlock()
	if hasOffset && hasKeys {
		return offset, keys, nil
	}

	keys = make(map[string]int64)
	var lastOffset int64

	file, err := os.Open(l.filePath(topic))
	if err != nil {
		if !os.IsNotExist(err) {
			return 0, nil, err
		}
	} else {
		defer file.Close()
		err = forEachJSONLLine(file, func(line []byte) (bool, error) {
			var e events.Event
			if jsonErr := json.Unmarshal(line, &e); jsonErr == nil {
				if e.Offset > lastOffset {
					lastOffset = e.Offset
				}
				if e.IdempotencyKey != "" {
					keys[e.IdempotencyKey] = e.Offset
				}
			}
			return false, nil
		})
		if err != nil {
			return 0, nil, err
		}
	}

	l.mu.Lock()
	l.offsets[topic] = lastOffset
	l.idempotency[topic] = keys
	l.mu.Unlock()

	return lastOffset, keys, nil
}

func (l *FileEventLog) Append(topic string, event events.Event) (int64, error) {
	offset, _, err := l.AppendWithStatus(topic, event)
	return offset, err
}

// AppendWithStatus appends event to topic and returns (offset, deduplicated, err).
// If event.IdempotencyKey was already committed on this topic, it returns the
// original offset with deduplicated=true without writing a duplicate line.
func (l *FileEventLog) AppendWithStatus(topic string, event events.Event) (int64, bool, error) {
	if err := events.ValidateName(topic); err != nil {
		return 0, false, err
	}

	lock := l.getLock(topic)
	lock.Lock()
	defer lock.Unlock()

	curr, keys, err := l.hydrateTopicLocked(topic)
	if err != nil {
		return 0, false, err
	}

	if event.IdempotencyKey != "" {
		if existing, ok := keys[event.IdempotencyKey]; ok {
			return existing, true, nil
		}
	}

	event.Offset = curr + 1

	data, err := json.Marshal(event)
	if err != nil {
		return 0, false, err
	}
	data = append(data, '\n')

	file, err := l.getWriter(topic)
	if err != nil {
		return 0, false, err
	}

	if _, err := file.Write(data); err != nil {
		return 0, false, err
	}

	l.mu.Lock()
	shouldSync := l.syncWrites
	l.mu.Unlock()
	if shouldSync {
		if err := file.Sync(); err != nil {
			return 0, false, err
		}
	}

	l.mu.Lock()
	l.offsets[topic] = event.Offset
	if event.IdempotencyKey != "" {
		l.idempotency[topic][event.IdempotencyKey] = event.Offset
	}
	l.mu.Unlock()

	return event.Offset, false, nil
}

// GetTopicInfo returns metadata for a single topic (zeros if it does not yet exist).
func (l *FileEventLog) GetTopicInfo(topic string) (TopicInfo, error) {
	if err := events.ValidateName(topic); err != nil {
		return TopicInfo{}, err
	}

	lock := l.getLock(topic)
	lock.RLock()
	defer lock.RUnlock()

	info := TopicInfo{Name: topic}
	stat, err := os.Stat(l.filePath(topic))
	if err != nil {
		if os.IsNotExist(err) {
			return info, nil
		}
		return TopicInfo{}, err
	}
	info.SizeBytes = stat.Size()

	lastOffset, _, err := l.hydrateTopicLocked(topic)
	if err != nil {
		return TopicInfo{}, err
	}
	info.LatestOffset = lastOffset
	return info, nil
}

// ListTopics returns sorted metadata for all topics present on disk.
func (l *FileEventLog) ListTopics() ([]TopicInfo, error) {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return nil, err
	}

	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}
		topic := strings.TrimSuffix(entry.Name(), ".jsonl")
		if err := events.ValidateName(topic); err != nil {
			continue
		}
		names = append(names, topic)
	}
	sort.Strings(names)

	topics := make([]TopicInfo, 0, len(names))
	for _, name := range names {
		info, err := l.GetTopicInfo(name)
		if err != nil {
			return nil, err
		}
		topics = append(topics, info)
	}
	return topics, nil
}

// StreamFrom streams events with Offset >= offset in order.
// If limit > 0, at most limit events are passed to fn.
func (l *FileEventLog) StreamFrom(topic string, offset int64, limit int, fn func(events.Event) error) error {
	return l.StreamFromFiltered(topic, offset, limit, events.Filter{}, fn)
}

// StreamFromFiltered streams events with Offset >= offset that match filter.
// If limit > 0, at most limit matching events are passed to fn.
func (l *FileEventLog) StreamFromFiltered(topic string, offset int64, limit int, filter events.Filter, fn func(events.Event) error) error {
	if err := events.ValidateName(topic); err != nil {
		return err
	}

	lock := l.getLock(topic)
	lock.RLock()
	defer lock.RUnlock()

	file, err := os.Open(l.filePath(topic))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	count := 0
	return forEachJSONLLine(file, func(line []byte) (bool, error) {
		var e events.Event
		if err := json.Unmarshal(line, &e); err != nil {
			return false, nil
		}
		if e.Offset >= offset && filter.Matches(e) {
			if err := fn(e); err != nil {
				return false, err
			}
			count++
			if limit > 0 && count >= limit {
				return true, nil
			}
		}
		return false, nil
	})
}

func (l *FileEventLog) ReadFrom(topic string, offset int64) ([]events.Event, error) {
	result := make([]events.Event, 0)
	err := l.StreamFrom(topic, offset, 0, func(e events.Event) error {
		result = append(result, e)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
