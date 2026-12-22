package analyzer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/agentlog/agentlog/pkg/events"
)

const (
	loopRepeatThreshold    = 3
	failureStreakThreshold = 2
	fileThrashThreshold    = 3
)

type Warning struct {
	Kind    string `json:"kind"` // "loop_detected", "failure_streak", "file_thrashing"
	TraceID string `json:"trace_id"`
	Message string `json:"message"`
	Count   int    `json:"count"`
}

type Hotspot struct {
	Key   string `json:"key"`
	Count int    `json:"count"`
}

type ActionMix struct {
	Read    int `json:"read"`
	Edit    int `json:"edit"`
	Run     int `json:"run"`
	Search  int `json:"search"`
	Message int `json:"message"`
	Other   int `json:"other"`
}

type AgentStats struct {
	Agent            string  `json:"agent"`
	Sessions         int     `json:"sessions"`
	Events           int     `json:"events"`
	Errors           int     `json:"errors"`
	ErrorRate        float64 `json:"error_rate"`
	Warnings         int     `json:"warnings"`
	TotalTokens      int64   `json:"total_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
	HealthScore      int     `json:"health_score"`
}

type CategoryStats struct {
	Category         string  `json:"category"`
	Sessions         int     `json:"sessions"`
	Events           int     `json:"events"`
	Errors           int     `json:"errors"`
	TotalTokens      int64   `json:"total_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
	AvgHealthScore   int     `json:"avg_health_score"`
}

type ModelStats struct {
	Model            string  `json:"model"`
	Sessions         int     `json:"sessions"`
	Events           int     `json:"events"`
	Errors           int     `json:"errors"`
	ErrorRate        float64 `json:"error_rate"`
	TotalTokens      int64   `json:"total_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
}

type TraceSummary struct {
	TraceID          string    `json:"trace_id"`
	Category         string    `json:"category"`
	Events           int       `json:"events"`
	Errors           int       `json:"errors"`
	HealthScore      int       `json:"health_score"`
	DurationMS       int64     `json:"duration_ms"`
	AvgGapMS         int64     `json:"avg_gap_ms"`
	MaxGapMS         int64     `json:"max_gap_ms"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CachedTokens     int64     `json:"cached_tokens"`
	TotalTokens      int64     `json:"total_tokens"`
	WastedTokens     int64     `json:"wasted_tokens"`
	EstimatedCostUSD float64   `json:"estimated_cost_usd"`
	RetryChurnRate   float64   `json:"retry_churn_rate"`
	Producers        []string  `json:"producers"`
	Warnings         []Warning `json:"warnings"`
	FirstTS          int64     `json:"first_ts"`
	LastTS           int64     `json:"last_ts"`
}

type Report struct {
	Topic               string         `json:"topic"`
	TotalEvents         int            `json:"total_events"`
	TotalTraces         int            `json:"total_traces"`
	TotalErrors         int            `json:"total_errors"`
	AvgHealthScore      int            `json:"avg_health_score"`
	FirstTrySuccessRate float64        `json:"first_try_success_rate"`
	RetryChurnRate      float64        `json:"retry_churn_rate"`
	TotalInputTokens    int64          `json:"total_input_tokens"`
	TotalOutputTokens   int64          `json:"total_output_tokens"`
	TotalCachedTokens   int64          `json:"total_cached_tokens"`
	TotalTokens         int64          `json:"total_tokens"`
	WastedTokens        int64          `json:"wasted_tokens"`
	EstimatedCostUSD    float64        `json:"estimated_cost_usd"`
	MaxGapMS            int64          `json:"max_gap_ms"`
	AvgGapMS            int64          `json:"avg_gap_ms"`
	ActionMix           ActionMix       `json:"action_mix"`
	TaskCategories      []CategoryStats `json:"task_categories"`
	ModelBreakdown      []ModelStats    `json:"model_breakdown"`
	AgentScoreboard     []AgentStats    `json:"agent_scoreboard"`
	Warnings            []Warning      `json:"warnings"`
	Hotspots            []Hotspot      `json:"hotspots"`
	Traces              []TraceSummary `json:"traces"`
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

func asInt64(v interface{}) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	default:
		return 0
	}
}

func extractTokens(e events.Event) (inTok, outTok, cachedTok int64, model string) {
	m, ok := e.Payload.(map[string]interface{})
	if !ok {
		return 0, 0, 0, ""
	}
	inTok = asInt64(m["input_tokens"])
	outTok = asInt64(m["output_tokens"])
	cachedTok = asInt64(m["cache_read_tokens"])
	if ms, ok := m["model"].(string); ok {
		model = strings.ToLower(ms)
	}
	return inTok, outTok, cachedTok, model
}

// Rough per-1M-token USD estimates for local flight-recorder budgeting.
func estimateCostUSD(model string, inTok, outTok, cachedTok int64) float64 {
	inRate, outRate := 2.0, 8.0 // sensible blended default
	switch {
	case strings.Contains(model, "ollama"), strings.Contains(model, "llama"),
		strings.Contains(model, "mistral"), strings.Contains(model, "local"),
		strings.Contains(model, "phi-"), strings.Contains(model, "gemma"):
		// Local / open-weight self-hosted models default to $0 API cost.
		return 0
	case strings.Contains(model, "deepseek"):
		inRate, outRate = 0.27, 1.10
	case strings.Contains(model, "qwen"):
		inRate, outRate = 0.30, 1.20
	case strings.Contains(model, "opus"):
		inRate, outRate = 15.0, 75.0
	case strings.Contains(model, "sonnet"), strings.Contains(model, "claude"):
		inRate, outRate = 3.0, 15.0
	case strings.Contains(model, "haiku"):
		inRate, outRate = 0.8, 4.0
	case strings.Contains(model, "flash"):
		inRate, outRate = 0.15, 0.60
	case strings.Contains(model, "gemini"), strings.Contains(model, "pro"):
		inRate, outRate = 1.25, 5.0
	case strings.Contains(model, "codex"), strings.Contains(model, "o3"), strings.Contains(model, "o4"), strings.Contains(model, "gpt-5"):
		inRate, outRate = 2.5, 10.0
	case strings.Contains(model, "gpt-4o-mini"):
		inRate, outRate = 0.15, 0.60
	case strings.Contains(model, "gpt-4o"):
		inRate, outRate = 2.5, 10.0
	}
	cachedRate := inRate * 0.1
	cost := (float64(inTok)*inRate + float64(outTok)*outRate + float64(cachedTok)*cachedRate) / 1_000_000.0
	return cost
}

func roundUSD(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func roundPct(v float64) float64 {
	return math.Round(v*10) / 10
}

func classifyAction(e events.Event) string {
	t := strings.ToLower(e.Type)
	tool := ""
	if m, ok := e.Payload.(map[string]interface{}); ok {
		if s, ok := m["tool"].(string); ok {
			tool = strings.ToLower(s)
		}
		if _, hasCmd := m["command"]; hasCmd {
			return "run"
		}
	}
	combined := t + " " + tool
	switch {
	case strings.Contains(combined, "read") || strings.Contains(combined, "view") || strings.Contains(combined, "cat"):
		return "read"
	case strings.Contains(combined, "edit") || strings.Contains(combined, "write") || strings.Contains(combined, "patch"):
		return "edit"
	case strings.Contains(combined, "run") || strings.Contains(combined, "bash") || strings.Contains(combined, "shell") || strings.Contains(combined, "exec"):
		return "run"
	case strings.Contains(combined, "search") || strings.Contains(combined, "grep") || strings.Contains(combined, "find") || strings.Contains(combined, "glob"):
		return "search"
	case strings.Contains(combined, "user") || strings.Contains(combined, "assistant") || strings.Contains(combined, "planner") || strings.Contains(combined, "message"):
		return "message"
	default:
		return "other"
	}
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

func extractFilePath(e events.Event) string {
	m, ok := e.Payload.(map[string]interface{})
	if !ok {
		return ""
	}
	for _, field := range []string{"file", "path"} {
		if v, exists := m[field]; exists {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func computeHealthScore(evCount, errCount, warnCount int, churnRate float64) int {
	if evCount == 0 {
		return 100
	}
	score := 100.0
	errRate := float64(errCount) / float64(evCount)
	score -= errRate * 55.0
	score -= float64(warnCount) * 12.0
	score -= (churnRate / 100.0) * 20.0
	if score < 0 {
		return 0
	}
	if score > 100 {
		return 100
	}
	return int(math.Round(score))
}

func classifyTask(evs []events.Event) string {
	scores := map[string]int{
		"debugging": 0,
		"testing":   0,
		"coding":    0,
		"research":  0,
		"devops":    0,
	}
	for _, e := range evs {
		var buf strings.Builder
		buf.WriteString(strings.ToLower(e.Type))
		buf.WriteByte(' ')
		if m, ok := e.Payload.(map[string]interface{}); ok {
			for _, k := range []string{"tool", "command", "cmd", "file", "path", "preview", "summary", "goal", "error"} {
				if s, ok := m[k].(string); ok {
					buf.WriteString(strings.ToLower(s))
					buf.WriteByte(' ')
				}
			}
		}
		txt := buf.String()
		if isErrorEvent(e) || strings.Contains(txt, "debug") || strings.Contains(txt, "fix") ||
			strings.Contains(txt, "panic") || strings.Contains(txt, "traceback") || strings.Contains(txt, "bug") {
			scores["debugging"] += 2
		}
		if strings.Contains(txt, "go test") || strings.Contains(txt, "pytest") || strings.Contains(txt, "npm test") ||
			strings.Contains(txt, "vitest") || strings.Contains(txt, "jest") || strings.Contains(txt, "cargo test") ||
			strings.Contains(txt, "_test.") || strings.Contains(txt, ".spec.") {
			scores["testing"] += 3
		}
		if strings.Contains(txt, "git ") || strings.Contains(txt, "docker") || strings.Contains(txt, "gh ") ||
			strings.Contains(txt, "deploy") || strings.Contains(txt, "release") || strings.Contains(txt, "build") ||
			strings.Contains(txt, "ci.yml") || strings.Contains(txt, "release.yml") || strings.Contains(txt, "curl ") {
			scores["devops"] += 2
		}
		if strings.Contains(txt, "edit") || strings.Contains(txt, "write") || strings.Contains(txt, "patch") ||
			strings.Contains(txt, "refactor") || strings.Contains(txt, "implement") {
			scores["coding"] += 2
		}
		if strings.Contains(txt, "read") || strings.Contains(txt, "search") || strings.Contains(txt, "grep") ||
			strings.Contains(txt, "find") || strings.Contains(txt, "glob") || strings.Contains(txt, "research") ||
			strings.Contains(txt, "readme") {
			scores["research"] += 1
		}
	}

	best := "general"
	bestScore := 0
	for _, cat := range []string{"debugging", "testing", "devops", "coding", "research"} {
		if scores[cat] > bestScore {
			bestScore = scores[cat]
			best = cat
		}
	}
	return best
}

// Analyze produces a flight-recorder health, cost, pacing, and scoreboard report across events.
func Analyze(topic string, evs []events.Event) Report {
	report := Report{
		Topic:               topic,
		TotalEvents:         len(evs),
		AvgHealthScore:      100,
		FirstTrySuccessRate: 100,
		TaskCategories:      []CategoryStats{},
		ModelBreakdown:      []ModelStats{},
		AgentScoreboard:     []AgentStats{},
		Warnings:            []Warning{},
		Hotspots:            []Hotspot{},
		Traces:              []TraceSummary{},
	}

	type catAccum struct {
		stats     CategoryStats
		healthSum int
	}
	catMap := make(map[string]*catAccum)

	type modelAccum struct {
		stats    ModelStats
		sessions map[string]struct{}
	}
	modelMap := make(map[string]*modelAccum)

	byTrace := make(map[string][]events.Event)
	traceOrder := make([]string, 0)
	hotspotCounts := make(map[string]int)

	type agentAccum struct {
		stats    AgentStats
		sessions map[string]struct{}
	}
	agentMap := make(map[string]*agentAccum)

	var totalGapSum int64
	var totalGapCount int64
	var totalRepeatSteps int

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

		switch classifyAction(e) {
		case "read":
			report.ActionMix.Read++
		case "edit":
			report.ActionMix.Edit++
		case "run":
			report.ActionMix.Run++
		case "search":
			report.ActionMix.Search++
		case "message":
			report.ActionMix.Message++
		default:
			report.ActionMix.Other++
		}

		agentName := e.Producer
		if agentName == "" {
			agentName = "unknown"
		}
		acc, ok := agentMap[agentName]
		if !ok {
			acc = &agentAccum{
				stats:    AgentStats{Agent: agentName},
				sessions: make(map[string]struct{}),
			}
			agentMap[agentName] = acc
		}
		acc.stats.Events++
		acc.sessions[tid] = struct{}{}
	}

	report.TotalTraces = len(traceOrder)
	healthSum := 0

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
		repeatTokens := make(map[string]int64)
		fileCounts := make(map[string]int)
		streak := 0
		maxStreak := 0
		var prevTS int64
		var gapSum int64
		var gapCount int64

		for i, e := range list {
			agentName := e.Producer
			if agentName == "" {
				agentName = "unknown"
			}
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
					gapSum += gap
					gapCount++
					totalGapSum += gap
					totalGapCount++
					if gap > summary.MaxGapMS {
						summary.MaxGapMS = gap
					}
					if gap > report.MaxGapMS {
						report.MaxGapMS = gap
					}
				}
				prevTS = e.Timestamp
			}

			inTok, outTok, cachedTok, model := extractTokens(e)
			stepTokens := inTok + outTok + cachedTok
			stepCost := estimateCostUSD(model, inTok, outTok, cachedTok)

			summary.InputTokens += inTok
			summary.OutputTokens += outTok
			summary.CachedTokens += cachedTok
			summary.TotalTokens += stepTokens
			summary.EstimatedCostUSD += stepCost

			report.TotalInputTokens += inTok
			report.TotalOutputTokens += outTok
			report.TotalCachedTokens += cachedTok
			report.TotalTokens += stepTokens
			report.EstimatedCostUSD += stepCost

			if acc, ok := agentMap[agentName]; ok {
				acc.stats.TotalTokens += stepTokens
				acc.stats.EstimatedCostUSD += stepCost
			}

			modelKey := model
			if modelKey == "" {
				modelKey = "unspecified"
			}
			mAcc, ok := modelMap[modelKey]
			if !ok {
				mAcc = &modelAccum{
					stats:    ModelStats{Model: modelKey},
					sessions: make(map[string]struct{}),
				}
				modelMap[modelKey] = mAcc
			}
			mAcc.stats.Events++
			mAcc.stats.TotalTokens += stepTokens
			mAcc.stats.EstimatedCostUSD += stepCost
			mAcc.sessions[tid] = struct{}{}

			isErr := isErrorEvent(e)
			if isErr {
				summary.Errors++
				report.TotalErrors++
				summary.WastedTokens += stepTokens
				report.WastedTokens += stepTokens
				if acc, ok := agentMap[agentName]; ok {
					acc.stats.Errors++
				}
				mAcc.stats.Errors++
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
			repeatTokens[fp] += stepTokens

			if fpPath := extractFilePath(e); fpPath != "" {
				fileCounts[fpPath]++
			}
		}

		if summary.LastTS >= summary.FirstTS && summary.FirstTS > 0 {
			summary.DurationMS = summary.LastTS - summary.FirstTS
		}
		if gapCount > 0 {
			summary.AvgGapMS = gapSum / gapCount
		}

		traceRepeats := 0
		for fp, count := range repeatCounts {
			if count > 1 {
				traceRepeats += count - 1
			}
			if count >= loopRepeatThreshold {
				w := Warning{
					Kind:    "loop_detected",
					TraceID: tid,
					Message: fmt.Sprintf("possible loop: %s repeated %d times", repeatLabel[fp], count),
					Count:   count,
				}
				summary.Warnings = append(summary.Warnings, w)
				report.Warnings = append(report.Warnings, w)
				// Count loop tokens as wasted (avoid double counting if already error-flagged).
				if summary.WastedTokens == 0 && repeatTokens[fp] > 0 {
					summary.WastedTokens += repeatTokens[fp]
					report.WastedTokens += repeatTokens[fp]
				}
			}
		}
		totalRepeatSteps += traceRepeats

		if len(list) > 0 {
			summary.RetryChurnRate = roundPct(float64(traceRepeats) / float64(len(list)) * 100)
		}

		for filePath, count := range fileCounts {
			if count >= fileThrashThreshold {
				w := Warning{
					Kind:    "file_thrashing",
					TraceID: tid,
					Message: fmt.Sprintf("file touched %d times: %s", count, filePath),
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

		for p := range prodSet {
			summary.Producers = append(summary.Producers, p)
			if acc, ok := agentMap[p]; ok {
				acc.stats.Warnings += len(summary.Warnings)
			}
		}
		sort.Strings(summary.Producers)

		summary.Category = classifyTask(list)
		summary.EstimatedCostUSD = roundUSD(summary.EstimatedCostUSD)
		summary.HealthScore = computeHealthScore(summary.Events, summary.Errors, len(summary.Warnings), summary.RetryChurnRate)
		healthSum += summary.HealthScore

		cAcc, ok := catMap[summary.Category]
		if !ok {
			cAcc = &catAccum{stats: CategoryStats{Category: summary.Category}}
			catMap[summary.Category] = cAcc
		}
		cAcc.stats.Sessions++
		cAcc.stats.Events += summary.Events
		cAcc.stats.Errors += summary.Errors
		cAcc.stats.TotalTokens += summary.TotalTokens
		cAcc.stats.EstimatedCostUSD += summary.EstimatedCostUSD
		cAcc.healthSum += summary.HealthScore

		report.Traces = append(report.Traces, summary)
	}

	if report.TotalEvents > 0 {
		report.FirstTrySuccessRate = roundPct(float64(report.TotalEvents-report.TotalErrors) / float64(report.TotalEvents) * 100)
		report.RetryChurnRate = roundPct(float64(totalRepeatSteps) / float64(report.TotalEvents) * 100)
	}
	if report.TotalTraces > 0 {
		report.AvgHealthScore = int(math.Round(float64(healthSum) / float64(report.TotalTraces)))
	}
	if totalGapCount > 0 {
		report.AvgGapMS = totalGapSum / totalGapCount
	}
	report.EstimatedCostUSD = roundUSD(report.EstimatedCostUSD)

	for _, acc := range agentMap {
		acc.stats.Sessions = len(acc.sessions)
		if acc.stats.Events > 0 {
			acc.stats.ErrorRate = roundPct(float64(acc.stats.Errors) / float64(acc.stats.Events) * 100)
		}
		acc.stats.EstimatedCostUSD = roundUSD(acc.stats.EstimatedCostUSD)
		acc.stats.HealthScore = computeHealthScore(acc.stats.Events, acc.stats.Errors, acc.stats.Warnings, acc.stats.ErrorRate)
		report.AgentScoreboard = append(report.AgentScoreboard, acc.stats)
	}
	sort.Slice(report.AgentScoreboard, func(i, j int) bool {
		return report.AgentScoreboard[i].Events > report.AgentScoreboard[j].Events
	})

	for _, cAcc := range catMap {
		cAcc.stats.EstimatedCostUSD = roundUSD(cAcc.stats.EstimatedCostUSD)
		if cAcc.stats.Sessions > 0 {
			cAcc.stats.AvgHealthScore = int(math.Round(float64(cAcc.healthSum) / float64(cAcc.stats.Sessions)))
		}
		report.TaskCategories = append(report.TaskCategories, cAcc.stats)
	}
	sort.Slice(report.TaskCategories, func(i, j int) bool {
		return report.TaskCategories[i].Events > report.TaskCategories[j].Events
	})

	for _, mAcc := range modelMap {
		mAcc.stats.Sessions = len(mAcc.sessions)
		if mAcc.stats.Events > 0 {
			mAcc.stats.ErrorRate = roundPct(float64(mAcc.stats.Errors) / float64(mAcc.stats.Events) * 100)
		}
		mAcc.stats.EstimatedCostUSD = roundUSD(mAcc.stats.EstimatedCostUSD)
		report.ModelBreakdown = append(report.ModelBreakdown, mAcc.stats)
	}
	sort.Slice(report.ModelBreakdown, func(i, j int) bool {
		if report.ModelBreakdown[i].Model == "unspecified" && report.ModelBreakdown[j].Model != "unspecified" {
			return false
		}
		if report.ModelBreakdown[j].Model == "unspecified" && report.ModelBreakdown[i].Model != "unspecified" {
			return true
		}
		return report.ModelBreakdown[i].Events > report.ModelBreakdown[j].Events
	})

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
