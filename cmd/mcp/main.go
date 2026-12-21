package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const protocolVersion = "2024-11-05"

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  interface{}     `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDef struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	InputSchema interface{} `json:"inputSchema"`
}

type toolCallParams struct {
	Name      string                 `json:"name"`
	Arguments map[string]interface{} `json:"arguments"`
}

type textContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []textContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type Handler struct {
	baseURL string
	token   string
	client  *http.Client
}

func NewHandler(baseURL, token string, client *http.Client) *Handler {
	if client == nil {
		client = http.DefaultClient
	}
	return &Handler{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		client:  client,
	}
}

func toolDefinitions() []toolDef {
	return []toolDef{
		{
			Name:        "agentlog_topics",
			Description: "List all topics in agentlog with latest offset and disk size.",
			InputSchema: map[string]interface{}{
				"type":       "object",
				"properties": map[string]interface{}{},
			},
		},
		{
			Name:        "agentlog_topic_info",
			Description: "Get metadata and consumer group lag for a specific topic.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic": map[string]interface{}{"type": "string", "description": "Topic name"},
				},
				"required": []string{"topic"},
			},
		},
		{
			Name:        "agentlog_publish",
			Description: "Publish an event to an agentlog topic with optional trace_id, parent_id, and idempotency_key.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":           map[string]interface{}{"type": "string", "description": "Topic name"},
					"type":            map[string]interface{}{"type": "string", "description": "Event type"},
					"producer":        map[string]interface{}{"type": "string", "description": "Producer name (default: mcp)"},
					"trace_id":        map[string]interface{}{"type": "string", "description": "Optional trace identifier"},
					"parent_id":       map[string]interface{}{"type": "string", "description": "Optional parent event/span ID"},
					"idempotency_key": map[string]interface{}{"type": "string", "description": "Optional key to deduplicate retries"},
					"payload":         map[string]interface{}{"description": "JSON payload of any type"},
				},
				"required": []string{"topic", "type"},
			},
		},
		{
			Name:        "agentlog_replay",
			Description: "Replay historical events from a topic with optional offset, limit, and exact-match filters.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":    map[string]interface{}{"type": "string"},
					"offset":   map[string]interface{}{"type": "integer", "description": "Minimum offset (default: 0)"},
					"limit":    map[string]interface{}{"type": "integer", "description": "Maximum events to return"},
					"type":     map[string]interface{}{"type": "string"},
					"producer": map[string]interface{}{"type": "string"},
					"trace_id": map[string]interface{}{"type": "string"},
				},
				"required": []string{"topic"},
			},
		},
		{
			Name:        "agentlog_trace",
			Description: "Fetch all events belonging to a trace_id on a topic.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":    map[string]interface{}{"type": "string"},
					"trace_id": map[string]interface{}{"type": "string"},
				},
				"required": []string{"topic", "trace_id"},
			},
		},
		{
			Name:        "agentlog_await",
			Description: "Block until an event matching the filters exists or arrives on a topic.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":    map[string]interface{}{"type": "string"},
					"offset":   map[string]interface{}{"type": "integer"},
					"timeout":  map[string]interface{}{"type": "string", "description": "Go duration, e.g. 30s"},
					"type":     map[string]interface{}{"type": "string"},
					"producer": map[string]interface{}{"type": "string"},
					"trace_id": map[string]interface{}{"type": "string"},
				},
				"required": []string{"topic"},
			},
		},
		{
			Name:        "agentlog_claim",
			Description: "Claim the next available task from a competing consumer group queue with a lease.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":       map[string]interface{}{"type": "string"},
					"group":       map[string]interface{}{"type": "string"},
					"lease":       map[string]interface{}{"type": "string", "description": "Lease duration, e.g. 30s"},
					"max_retries": map[string]interface{}{"type": "integer", "description": "Max delivery attempts before DLQ"},
				},
				"required": []string{"topic", "group"},
			},
		},
		{
			Name:        "agentlog_ack",
			Description: "Acknowledge completion of a claimed event offset for a consumer group.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":  map[string]interface{}{"type": "string"},
					"group":  map[string]interface{}{"type": "string"},
					"offset": map[string]interface{}{"type": "integer"},
				},
				"required": []string{"topic", "group", "offset"},
			},
		},
		{
			Name:        "agentlog_nack",
			Description: "Release a claimed event for retry, or send it to <topic>.dlq after max retries.",
			InputSchema: map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"topic":  map[string]interface{}{"type": "string"},
					"group":  map[string]interface{}{"type": "string"},
					"offset": map[string]interface{}{"type": "integer"},
					"reason": map[string]interface{}{"type": "string"},
				},
				"required": []string{"topic", "group", "offset"},
			},
		},
	}
}

func (h *Handler) doRequest(method, path string, body interface{}) (int, string, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, "", err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, h.baseURL+path, reader)
	if err != nil {
		return 0, "", err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, strings.TrimSpace(string(data)), nil
}

func strArg(args map[string]interface{}, key string) string {
	if v, ok := args[key]; ok && v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func int64Arg(args map[string]interface{}, key string) (int64, bool) {
	v, ok := args[key]
	if !ok || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func textResult(text string, isErr bool) toolCallResult {
	return toolCallResult{
		Content: []textContent{{Type: "text", Text: text}},
		IsError: isErr,
	}
}

func (h *Handler) callTool(name string, args map[string]interface{}) toolCallResult {
	var (
		status int
		body   string
		err    error
	)

	switch name {
	case "agentlog_topics":
		status, body, err = h.doRequest(http.MethodGet, "/topics", nil)

	case "agentlog_topic_info":
		topic := strArg(args, "topic")
		if topic == "" {
			return textResult("missing required argument: topic", true)
		}
		status, body, err = h.doRequest(http.MethodGet, "/topics/"+url.PathEscape(topic)+"/info", nil)

	case "agentlog_publish":
		topic := strArg(args, "topic")
		evType := strArg(args, "type")
		if topic == "" || evType == "" {
			return textResult("missing required arguments: topic and type", true)
		}
		producer := strArg(args, "producer")
		if producer == "" {
			producer = "mcp"
		}
		payload := map[string]interface{}{
			"producer": producer,
			"type":     evType,
			"payload":  args["payload"],
		}
		if tr := strArg(args, "trace_id"); tr != "" {
			payload["trace_id"] = tr
		}
		if p := strArg(args, "parent_id"); p != "" {
			payload["parent_id"] = p
		}
		if k := strArg(args, "idempotency_key"); k != "" {
			payload["idempotency_key"] = k
		}
		status, body, err = h.doRequest(http.MethodPost, "/topics/"+url.PathEscape(topic)+"/events", payload)

	case "agentlog_replay", "agentlog_trace":
		topic := strArg(args, "topic")
		if topic == "" {
			return textResult("missing required argument: topic", true)
		}
		q := url.Values{}
		if off, ok := int64Arg(args, "offset"); ok {
			q.Set("offset", strconv.FormatInt(off, 10))
		}
		if lim, ok := int64Arg(args, "limit"); ok && lim > 0 {
			q.Set("limit", strconv.FormatInt(lim, 10))
		}
		if t := strArg(args, "type"); t != "" {
			q.Set("type", t)
		}
		if p := strArg(args, "producer"); p != "" {
			q.Set("producer", p)
		}
		if tr := strArg(args, "trace_id"); tr != "" {
			q.Set("trace_id", tr)
		}
		path := "/topics/" + url.PathEscape(topic) + "/replay"
		if enc := q.Encode(); enc != "" {
			path += "?" + enc
		}
		status, body, err = h.doRequest(http.MethodGet, path, nil)
		if err == nil && status < 300 && body == "" {
			body = "[]"
		}

	case "agentlog_await":
		topic := strArg(args, "topic")
		if topic == "" {
			return textResult("missing required argument: topic", true)
		}
		q := url.Values{}
		if off, ok := int64Arg(args, "offset"); ok {
			q.Set("offset", strconv.FormatInt(off, 10))
		}
		if to := strArg(args, "timeout"); to != "" {
			q.Set("timeout", to)
		}
		if t := strArg(args, "type"); t != "" {
			q.Set("type", t)
		}
		if p := strArg(args, "producer"); p != "" {
			q.Set("producer", p)
		}
		if tr := strArg(args, "trace_id"); tr != "" {
			q.Set("trace_id", tr)
		}
		path := "/topics/" + url.PathEscape(topic) + "/await"
		if enc := q.Encode(); enc != "" {
			path += "?" + enc
		}
		status, body, err = h.doRequest(http.MethodGet, path, nil)

	case "agentlog_claim":
		topic := strArg(args, "topic")
		group := strArg(args, "group")
		if topic == "" || group == "" {
			return textResult("missing required arguments: topic and group", true)
		}
		reqBody := map[string]interface{}{}
		if lease := strArg(args, "lease"); lease != "" {
			reqBody["lease"] = lease
		}
		if mr, ok := int64Arg(args, "max_retries"); ok && mr > 0 {
			reqBody["max_retries"] = mr
		}
		path := fmt.Sprintf("/topics/%s/groups/%s/claim", url.PathEscape(topic), url.PathEscape(group))
		status, body, err = h.doRequest(http.MethodPost, path, reqBody)
		if err == nil && status == http.StatusNoContent {
			return textResult(`{"status":"empty"}`, false)
		}

	case "agentlog_ack":
		topic := strArg(args, "topic")
		group := strArg(args, "group")
		off, ok := int64Arg(args, "offset")
		if topic == "" || group == "" || !ok {
			return textResult("missing required arguments: topic, group, and offset", true)
		}
		path := fmt.Sprintf("/topics/%s/groups/%s/ack", url.PathEscape(topic), url.PathEscape(group))
		status, body, err = h.doRequest(http.MethodPost, path, map[string]int64{"offset": off})

	case "agentlog_nack":
		topic := strArg(args, "topic")
		group := strArg(args, "group")
		off, ok := int64Arg(args, "offset")
		if topic == "" || group == "" || !ok {
			return textResult("missing required arguments: topic, group, and offset", true)
		}
		path := fmt.Sprintf("/topics/%s/groups/%s/nack", url.PathEscape(topic), url.PathEscape(group))
		status, body, err = h.doRequest(http.MethodPost, path, map[string]interface{}{
			"offset": off,
			"reason": strArg(args, "reason"),
		})

	default:
		return textResult("unknown tool: "+name, true)
	}

	if err != nil {
		return textResult("request failed: "+err.Error(), true)
	}
	if status >= 400 {
		return textResult(fmt.Sprintf("HTTP %d: %s", status, body), true)
	}
	return textResult(body, false)
}

func (h *Handler) HandleLine(line []byte) ([]byte, bool) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return nil, false
	}

	var req rpcRequest
	if err := json.Unmarshal(line, &req); err != nil {
		resp := rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		}
		out, _ := json.Marshal(resp)
		return out, true
	}

	// Notifications have no id and expect no response.
	if len(req.ID) == 0 {
		return nil, false
	}

	var resp rpcResponse
	resp.JSONRPC = "2.0"
	resp.ID = req.ID

	switch req.Method {
	case "initialize":
		resp.Result = map[string]interface{}{
			"protocolVersion": protocolVersion,
			"capabilities": map[string]interface{}{
				"tools": map[string]interface{}{},
			},
			"serverInfo": map[string]interface{}{
				"name":    "agentlog-mcp",
				"version": "0.1.0",
			},
		}
	case "ping":
		resp.Result = map[string]interface{}{}
	case "tools/list":
		resp.Result = map[string]interface{}{
			"tools": toolDefinitions(),
		}
	case "tools/call":
		var params toolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp.Error = &rpcError{Code: -32602, Message: "invalid params"}
		} else {
			resp.Result = h.callTool(params.Name, params.Arguments)
		}
	default:
		resp.Error = &rpcError{Code: -32601, Message: "method not found: " + req.Method}
	}

	out, _ := json.Marshal(resp)
	return out, true
}

func main() {
	defaultURL := os.Getenv("AGENTLOG_URL")
	if defaultURL == "" {
		defaultURL = "http://localhost:8080"
	}
	serverURL := flag.String("server", defaultURL, "agentlog server URL (env: AGENTLOG_URL)")
	token := flag.String("token", os.Getenv("AGENTLOG_TOKEN"), "optional bearer token (env: AGENTLOG_TOKEN)")
	flag.Parse()

	h := NewHandler(*serverURL, *token, http.DefaultClient)

	reader := bufio.NewReader(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)

	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if out, ok := h.HandleLine(line); ok {
				_, _ = writer.Write(out)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			}
		}
		if err != nil {
			if err != io.EOF {
				fmt.Fprintf(os.Stderr, "agentlog-mcp read error: %v\n", err)
			}
			return
		}
	}
}
