package analyzer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/agentlog/agentlog/pkg/events"
)

const (
	loopRepeatThreshold    = 3
	failureStreakThreshold = 2
)

type Warning struct {
	Kind    string `json:"kind"` // "loop_detected", "failure_streak"
	TraceID string `json:"trace_id"`
	Message string `json:"message"`
	Count   int    `json:"count"`
}

type Hotspot struct {
	Key   string `json:"key"`
	Count int    `json:"count"`
}

type TraceSummary struct {
	TraceID    string    `json:"trace_id"`
	Events     int       `json:"events"`
	Errors     int       `json:"errors"`
	DurationMS int64     `json:"duration_ms"`
	MaxGapMS   int64     `json:"max_gap_ms"`
	Producers  []string  `json:"producers"`
	Warnings   []Warning `json:"warnings"`
	FirstTS    int64     `json:"first_ts"`
	LastTS     int64     `json:"last_ts"`
}

type Report struct {
	Topic       string         `json:"topic"`
	TotalEvents int            `json:"total_events"`
	TotalTraces int            `json:"total_traces"`
	TotalErrors int            `json:"total_errors"`
	Warnings    []Warning      `json:"warnings"`
	Hotspots    []Hotspot      `json:"hotspots"`
	Traces      []TraceSummary `json:"traces"`
}

func isErrorEvent(e events.Event) bool {
	t := strings.ToLower(e.Type)
	if strings.Contains(t, "fail") || strings.Contains(t, "error") ||
		strings.Contains(t, "nack") || strings.Contains(t, "dead_letter") {
		return true
	}
	if m, ok := e.Payload.(map[string]interface{}); ok {
		if v, exists := m["ok"]; exists {
			if b, isBool := v.(bool); isBool && !b {
				return true
			}
		}
		if code, exists := m["exit_code"]; exists {
			if f, isNum := code.(float64); isNum && f != 0 {
				return true
			}
		}
		if errVal, exists := m["error"]; exists && errVal != nil && fmt.Sprint(errVal) != "" {
			return true
		}
	}
	return false
}

func payloadFingerprint(e events.Event) string {
	raw, err := json.Marshal(e.Payload)
	if err != nil {
		raw = []byte(fmt.Sprint(e.Payload))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func extractHotspotKey(e events.Event) string {
	m, ok := e.Payload.(map[string]interface{})
	if !ok {
		return ""
	}
	for _, field := range []string{"file", "path", "command", "cmd", "tool"} {
		if v, exists := m[field]; exists {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return field + ":" + strings.TrimSpace(s)
			}
		}
	}
	return ""
}

// Analyze produces a flight-recorder health report across the given events.
func Analyze(topic string, evs []events.Event) Report {
	report := Report{
		Topic:       topic,
		TotalEvents: len(evs),
		Warnings:    []Warning{},
		Hotspots:    []Hotspot{},
		Traces:      []TraceSummary{},
	}

	byTrace := make(map[string][]events.Event)
	traceOrder := make([]string, 0)
	hotspotCounts := make(map[string]int)

	for _, e := range evs {
		tid := e.TraceID
		if tid == "" {
			tid = "(no trace_id)"
		}
		if _, exists := byTrace[tid]; !exists {
			traceOrder = append(traceOrder, tid)
		}
		byTrace[tid] = append(byTrace[tid], e)

		if hk := extractHotspotKey(e); hk != "" {
			hotspotCounts[hk]++
		}
	}

	report.TotalTraces = len(traceOrder)

	for _, tid := range traceOrder {
		list := byTrace[tid]
		summary := TraceSummary{
			TraceID:  tid,
			Events:   len(list),
			Warnings: []Warning{},
		}

		prodSet := make(map[string]struct{})
		repeatCounts := make(map[string]int)
		repeatLabel := make(map[string]string)
		streak := 0
		maxStreak := 0
		var prevTS int64

		for i, e := range list {
			if e.Producer != "" {
				prodSet[e.Producer] = struct{}{}
			}
			if e.Timestamp > 0 {
				if summary.FirstTS == 0 || e.Timestamp < summary.FirstTS {
					summary.FirstTS = e.Timestamp
				}
				if e.Timestamp > summary.LastTS {
					summary.LastTS = e.Timestamp
				}
				if i > 0 && prevTS > 0 && e.Timestamp > prevTS {
					gap := e.Timestamp - prevTS
					if gap > summary.MaxGapMS {
						summary.MaxGapMS = gap
					}
				}
				prevTS = e.Timestamp
			}

			if isErrorEvent(e) {
				summary.Errors++
				report.TotalErrors++
				streak++
				if streak > maxStreak {
					maxStreak = streak
				}
			} else {
				streak = 0
			}

			fp := fmt.Sprintf("%s|%s|%s", e.Producer, e.Type, payloadFingerprint(e))
			repeatCounts[fp]++
			repeatLabel[fp] = fmt.Sprintf("%s/%s", e.Producer, e.Type)
		}

		if summary.LastTS >= summary.FirstTS && summary.FirstTS > 0 {
			summary.DurationMS = summary.LastTS - summary.FirstTS
		}

		for p := range prodSet {
			summary.Producers = append(summary.Producers, p)
		}
		sort.Strings(summary.Producers)

		for fp, count := range repeatCounts {
			if count >= loopRepeatThreshold {
				w := Warning{
					Kind:    "loop_detected",
					TraceID: tid,
					Message: fmt.Sprintf("possible loop: %s repeated %d times", repeatLabel[fp], count),
					Count:   count,
				}
				summary.Warnings = append(summary.Warnings, w)
				report.Warnings = append(report.Warnings, w)
			}
		}

		if maxStreak >= failureStreakThreshold {
			w := Warning{
				Kind:    "failure_streak",
				TraceID: tid,
				Message: fmt.Sprintf("%d consecutive failures detected", maxStreak),
				Count:   maxStreak,
			}
			summary.Warnings = append(summary.Warnings, w)
			report.Warnings = append(report.Warnings, w)
		}

		report.Traces = append(report.Traces, summary)
	}

	for k, c := range hotspotCounts {
		report.Hotspots = append(report.Hotspots, Hotspot{Key: k, Count: c})
	}
	sort.Slice(report.Hotspots, func(i, j int) bool {
		if report.Hotspots[i].Count != report.Hotspots[j].Count {
			return report.Hotspots[i].Count > report.Hotspots[j].Count
		}
		return report.Hotspots[i].Key < report.Hotspots[j].Key
	})
	if len(report.Hotspots) > 10 {
		report.Hotspots = report.Hotspots[:10]
	}

	// Put traces with warnings or errors first for immediate triage.
	sort.SliceStable(report.Traces, func(i, j int) bool {
		wi := len(report.Traces[i].Warnings)
		wj := len(report.Traces[j].Warnings)
		if wi != wj {
			return wi > wj
		}
		if report.Traces[i].Errors != report.Traces[j].Errors {
			return report.Traces[i].Errors > report.Traces[j].Errors
		}
		return report.Traces[i].LastTS > report.Traces[j].LastTS
	})

	return report
}
