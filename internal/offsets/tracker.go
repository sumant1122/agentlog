package offsets

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/agentlog/agentlog/pkg/events"
)

type Tracker struct {
	dir string
	mu  sync.Mutex
}

func NewTracker(dir string) (*Tracker, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	return &Tracker{dir: dir}, nil
}

func (t *Tracker) filePath(topic, consumerGroup string) string {
	return filepath.Join(t.dir, topic, fmt.Sprintf("%s.offset", consumerGroup))
}

func (t *Tracker) GetOffset(topic, consumerGroup string) (int64, error) {
	if err := events.ValidateName(topic); err != nil {
		return 0, err
	}
	if err := events.ValidateName(consumerGroup); err != nil {
		return 0, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	data, err := os.ReadFile(t.filePath(topic, consumerGroup))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}

	val := strings.TrimSpace(string(data))
	offset, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, err
	}

	return offset, nil
}

func (t *Tracker) CommitOffset(topic, consumerGroup string, offset int64) error {
	if err := events.ValidateName(topic); err != nil {
		return err
	}
	if err := events.ValidateName(consumerGroup); err != nil {
		return err
	}
	if offset < 0 {
		return fmt.Errorf("offset must be >= 0, got %d", offset)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	target := t.filePath(topic, consumerGroup)
	topicDir := filepath.Dir(target)
	if err := os.MkdirAll(topicDir, 0755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(topicDir, consumerGroup+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()

	if _, err := fmt.Fprintf(tmp, "%d\n", offset); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}

	if err := os.Rename(tmpName, target); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// ListGroups returns all committed consumer groups and their offsets for a topic.
func (t *Tracker) ListGroups(topic string) (map[string]int64, error) {
	if err := events.ValidateName(topic); err != nil {
		return nil, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	result := make(map[string]int64)
	topicDir := filepath.Join(t.dir, topic)
	entries, err := os.ReadDir(topicDir)
	if err != nil {
		if os.IsNotExist(err) {
			return result, nil
		}
		return nil, err
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".offset") {
			continue
		}
		group := strings.TrimSuffix(entry.Name(), ".offset")
		data, err := os.ReadFile(filepath.Join(topicDir, entry.Name()))
		if err != nil {
			continue
		}
		offset, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err != nil {
			continue
		}
		result[group] = offset
	}
	return result, nil
}
