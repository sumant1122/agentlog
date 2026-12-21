package events

import (
	"fmt"
	"regexp"
)

var validNameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// ValidateName ensures a topic or consumer group name is safe for use in file paths.
func ValidateName(name string) error {
	if name == "" || name == "." || name == ".." || len(name) > 128 || !validNameRe.MatchString(name) {
		return fmt.Errorf("invalid name %q: must be 1-128 chars matching [a-zA-Z0-9._-] and not '.' or '..'", name)
	}
	return nil
}

type Event struct {
	Offset         int64       `json:"offset"`
	Timestamp      int64       `json:"timestamp"`
	Producer       string      `json:"producer"`
	Type           string      `json:"type"`
	TraceID        string      `json:"trace_id"`
	ParentID       string      `json:"parent_id,omitempty"`
	IdempotencyKey string      `json:"idempotency_key,omitempty"`
	Payload        interface{} `json:"payload"`
}

// Filter restricts events by optional exact-match fields.
type Filter struct {
	Type     string
	Producer string
	TraceID  string
}

func (f Filter) Matches(e Event) bool {
	if f.Type != "" && e.Type != f.Type {
		return false
	}
	if f.Producer != "" && e.Producer != f.Producer {
		return false
	}
	if f.TraceID != "" && e.TraceID != f.TraceID {
		return false
	}
	return true
}
