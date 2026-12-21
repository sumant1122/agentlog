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
	"sync"

	"github.com/agentlog/agentlog/pkg/events"
)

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
		dir:        dir,
		offsets:    make(map[string]int64),
		writers:    make(map[string]*os.File),
		topicLocks: make(map[string]*sync.RWMutex),
		syncWrites: true,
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

func (l *FileEventLog) currentOffset(topic string) (int64, error) {
	l.mu.Lock()
	if offset, exists := l.offsets[topic]; exists {
		l.mu.Unlock()
		return offset, nil
	}
	l.mu.Unlock()

	path := l.filePath(topic)
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer file.Close()

	var lastOffset int64
	err = forEachJSONLLine(file, func(line []byte) (bool, error) {
		var e events.Event
		if jsonErr := json.Unmarshal(line, &e); jsonErr == nil && e.Offset > lastOffset {
			lastOffset = e.Offset
		}
		return false, nil
	})
	if err != nil {
		return 0, err
	}

	l.mu.Lock()
	l.offsets[topic] = lastOffset
	l.mu.Unlock()

	return lastOffset, nil
}

func (l *FileEventLog) Append(topic string, event events.Event) (int64, error) {
	if err := events.ValidateName(topic); err != nil {
		return 0, err
	}

	lock := l.getLock(topic)
	lock.Lock()
	defer lock.Unlock()

	curr, err := l.currentOffset(topic)
	if err != nil {
		return 0, err
	}

	event.Offset = curr + 1

	data, err := json.Marshal(event)
	if err != nil {
		return 0, err
	}
	data = append(data, '\n')

	file, err := l.getWriter(topic)
	if err != nil {
		return 0, err
	}

	if _, err := file.Write(data); err != nil {
		return 0, err
	}

	l.mu.Lock()
	shouldSync := l.syncWrites
	l.mu.Unlock()
	if shouldSync {
		if err := file.Sync(); err != nil {
			return 0, err
		}
	}

	l.mu.Lock()
	l.offsets[topic] = event.Offset
	l.mu.Unlock()

	return event.Offset, nil
}

// StreamFrom streams events with Offset >= offset in order.
// If limit > 0, at most limit events are passed to fn.
func (l *FileEventLog) StreamFrom(topic string, offset int64, limit int, fn func(events.Event) error) error {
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
		if e.Offset >= offset {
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
