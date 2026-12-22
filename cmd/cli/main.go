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
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/agentlog/agentlog/pkg/events"
)

type authTransport struct {
	token string
	base  http.RoundTripper
}

func (a authTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if a.token != "" {
		req = req.Clone(req.Context())
		req.Header.Set("Authorization", "Bearer "+a.token)
	}
	base := a.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

func defaultServerURL() string {
	if v := strings.TrimSpace(os.Getenv("AGENTLOG_URL")); v != "" {
		return strings.TrimRight(v, "/")
	}
	return "http://localhost:8080"
}

func main() {
	if token := os.Getenv("AGENTLOG_TOKEN"); token != "" {
		http.DefaultClient = &http.Client{Transport: authTransport{token: token}}
	}
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	serverURL := defaultServerURL()
	cmd := os.Args[1]
	args := os.Args[2:]

	// Allow global --server before the subcommand as well.
	if cmd == "--server" || cmd == "-server" {
		if len(os.Args) < 4 {
			printUsage()
			os.Exit(1)
		}
		serverURL = strings.TrimRight(os.Args[2], "/")
		cmd = os.Args[3]
		args = os.Args[4:]
	} else if strings.HasPrefix(cmd, "--server=") || strings.HasPrefix(cmd, "-server=") {
		serverURL = strings.TrimRight(strings.SplitN(cmd, "=", 2)[1], "/")
		if len(os.Args) < 3 {
			printUsage()
			os.Exit(1)
		}
		cmd = os.Args[2]
		args = os.Args[3:]
	}

	switch cmd {
	case "topics":
		fs := flag.NewFlagSet("topics", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		_ = fs.Parse(args)
		listTopics(strings.TrimRight(*srv, "/"))

	case "info":
		fs := flag.NewFlagSet("info", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog info [--server URL] <topic>")
			os.Exit(1)
		}
		topicInfo(strings.TrimRight(*srv, "/"), fs.Arg(0))

	case "tail":
		fs := flag.NewFlagSet("tail", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		offset := fs.String("offset", "", "start replaying from offset before live tail")
		evType := fs.String("type", "", "filter by event type")
		producer := fs.String("producer", "", "filter by producer")
		traceID := fs.String("trace-id", "", "filter by trace_id")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog tail [flags] <topic>")
			os.Exit(1)
		}
		tail(strings.TrimRight(*srv, "/"), fs.Arg(0), *offset, *evType, *producer, *traceID)

	case "publish":
		fs := flag.NewFlagSet("publish", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		producer := fs.String("producer", "cli", "event producer")
		traceID := fs.String("trace-id", "", "trace_id")
		parentID := fs.String("parent-id", "", "parent_id")
		idemKey := fs.String("idempotency-key", "", "idempotency key for deduplication")
		_ = fs.Parse(args)
		if fs.NArg() < 2 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog publish [flags] <topic> <type> [payload]")
			os.Exit(1)
		}
		payloadStr := "{}"
		if fs.NArg() > 2 {
			payloadStr = fs.Arg(2)
		}
		publish(strings.TrimRight(*srv, "/"), fs.Arg(0), fs.Arg(1), payloadStr, *producer, *traceID, *parentID, *idemKey)

	case "replay":
		fs := flag.NewFlagSet("replay", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		offset := fs.Int64("offset", 0, "starting offset")
		limit := fs.Int("limit", 0, "max events to return (0 = unlimited)")
		evType := fs.String("type", "", "filter by event type")
		producer := fs.String("producer", "", "filter by producer")
		traceID := fs.String("trace-id", "", "filter by trace_id")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog replay [flags] <topic>")
			os.Exit(1)
		}
		replay(strings.TrimRight(*srv, "/"), fs.Arg(0), *offset, *limit, *evType, *producer, *traceID)

	case "trace":
		fs := flag.NewFlagSet("trace", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		_ = fs.Parse(args)
		if fs.NArg() < 2 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog trace [--server URL] <topic> <trace_id>")
			os.Exit(1)
		}
		replay(strings.TrimRight(*srv, "/"), fs.Arg(0), 0, 0, "", "", fs.Arg(1))

	case "await":
		fs := flag.NewFlagSet("await", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		offset := fs.String("offset", "", "minimum offset to match")
		timeout := fs.String("timeout", "30s", "max wait duration (e.g. 30s)")
		evType := fs.String("type", "", "filter by event type")
		producer := fs.String("producer", "", "filter by producer")
		traceID := fs.String("trace-id", "", "filter by trace_id")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog await [flags] <topic>")
			os.Exit(1)
		}
		awaitEvent(strings.TrimRight(*srv, "/"), fs.Arg(0), *offset, *timeout, *evType, *producer, *traceID)

	case "offset":
		if len(args) < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog offset <get|commit> [flags] <topic> <group> [offset]")
			os.Exit(1)
		}
		sub := args[0]
		fs := flag.NewFlagSet("offset "+sub, flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		_ = fs.Parse(args[1:])
		base := strings.TrimRight(*srv, "/")
		switch sub {
		case "get":
			if fs.NArg() < 2 {
				fmt.Fprintln(os.Stderr, "Usage: agentlog offset get [--server URL] <topic> <group>")
				os.Exit(1)
			}
			getOffset(base, fs.Arg(0), fs.Arg(1))
		case "commit":
			if fs.NArg() < 3 {
				fmt.Fprintln(os.Stderr, "Usage: agentlog offset commit [--server URL] <topic> <group> <offset>")
				os.Exit(1)
			}
			off, err := strconv.ParseInt(fs.Arg(2), 10, 64)
			if err != nil || off < 0 {
				fmt.Fprintln(os.Stderr, "offset must be a non-negative integer")
				os.Exit(1)
			}
			commitOffset(base, fs.Arg(0), fs.Arg(1), off)
		default:
			fmt.Fprintf(os.Stderr, "unknown offset subcommand %q\n", sub)
			os.Exit(1)
		}

	case "analyze":
		fs := flag.NewFlagSet("analyze", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		traceID := fs.String("trace-id", "", "optional trace_id filter")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog analyze [--server URL] [--trace-id ID] <topic>")
			os.Exit(1)
		}
		analyzeTopic(strings.TrimRight(*srv, "/"), fs.Arg(0), *traceID)

	case "record":
		fs := flag.NewFlagSet("record", flag.ExitOnError)
		srv := fs.String("server", serverURL, "agentlog server URL")
		topic := fs.String("topic", "runs", "topic to record into")
		producer := fs.String("producer", "agent", "producer label")
		traceID := fs.String("trace-id", "", "trace_id (defaults to run-<unix_ms>)")
		_ = fs.Parse(args)
		cmdArgs := fs.Args()
		if len(cmdArgs) == 0 {
			fmt.Fprintln(os.Stderr, "Usage: agentlog record [flags] -- <command> [args...]")
			os.Exit(1)
		}
		code := recordCommand(strings.TrimRight(*srv, "/"), *topic, *producer, *traceID, cmdArgs)
		os.Exit(code)

	default:
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("agentlog CLI (set AGENTLOG_URL or --server to override http://localhost:8080)")
	fmt.Println("Commands:")
	fmt.Println("  record [flags] -- <command> [args...]                        Record a command/agent run into the flight recorder")
	fmt.Println("  analyze [--trace-id ID] <topic>                              Detect loops, failure streaks, and hotspots")
	fmt.Println("  topics [--server URL]                                        List all topics")
	fmt.Println("  info [--server URL] <topic>                                  Show topic info and consumer lag")
	fmt.Println("  publish [flags] <topic> <type> [payload]                     Publish an event")
	fmt.Println("  tail [flags] <topic>                                         Stream events live (optional --offset + filters)")
	fmt.Println("  replay [flags] <topic>                                       Replay events from log")
	fmt.Println("  trace [--server URL] <topic> <trace_id>                      Replay all events for a trace_id")
	fmt.Println("  await [flags] <topic>                                        Block until a matching event arrives")
	fmt.Println("  offset get [--server URL] <topic> <group>                    Get committed offset")
	fmt.Println("  offset commit [--server URL] <topic> <group> <offset>        Commit consumer group offset")
}

func buildQuery(offset, limit, timeout, evType, producer, traceID string) string {
	q := url.Values{}
	if offset != "" {
		q.Set("offset", offset)
	}
	if limit != "" {
		q.Set("limit", limit)
	}
	if timeout != "" {
		q.Set("timeout", timeout)
	}
	if evType != "" {
		q.Set("type", evType)
	}
	if producer != "" {
		q.Set("producer", producer)
	}
	if traceID != "" {
		q.Set("trace_id", traceID)
	}
	if enc := q.Encode(); enc != "" {
		return "?" + enc
	}
	return ""
}

func printJSONResponse(target string) {
	resp, err := http.Get(target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "Server returned %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}
	fmt.Println(strings.TrimSpace(string(body)))
}

func listTopics(serverURL string) {
	printJSONResponse(serverURL + "/topics")
}

func topicInfo(serverURL, topic string) {
	printJSONResponse(fmt.Sprintf("%s/topics/%s/info", serverURL, url.PathEscape(topic)))
}

func getOffset(serverURL, topic, group string) {
	printJSONResponse(fmt.Sprintf("%s/topics/%s/groups/%s/offset", serverURL, url.PathEscape(topic), url.PathEscape(group)))
}

func commitOffset(serverURL, topic, group string, offset int64) {
	payload, _ := json.Marshal(map[string]int64{"offset": offset})
	target := fmt.Sprintf("%s/topics/%s/groups/%s/offset", serverURL, url.PathEscape(topic), url.PathEscape(group))
	resp, err := http.Post(target, "application/json", bytes.NewReader(payload))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "Server returned %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}
	fmt.Println(strings.TrimSpace(string(body)))
}

func awaitEvent(serverURL, topic, offset, timeout, evType, producer, traceID string) {
	target := fmt.Sprintf("%s/topics/%s/await%s", serverURL, url.PathEscape(topic), buildQuery(offset, "", timeout, evType, producer, traceID))
	printJSONResponse(target)
}

func tail(serverURL, topic, offset, evType, producer, traceID string) {
	target := fmt.Sprintf("%s/topics/%s/subscribe%s", serverURL, url.PathEscape(topic), buildQuery(offset, "", "", evType, producer, traceID))
	resp, err := http.Get(target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fmt.Fprintf(os.Stderr, "Server returned %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}

	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Fprintf(os.Stderr, "Read error: %v\n", err)
			os.Exit(1)
		}

		line = strings.TrimSpace(line)
		if len(line) == 0 || line[0] == ':' {
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			fmt.Println(line[6:])
		}
	}
}

func publish(serverURL, topic, typ, payloadStr, producer, traceID, parentID, idemKey string) {
	var payload interface{}
	if err := json.Unmarshal([]byte(payloadStr), &payload); err != nil {
		payload = payloadStr
	}

	event := events.Event{
		Producer:       producer,
		Type:           typ,
		TraceID:        traceID,
		ParentID:       parentID,
		IdempotencyKey: idemKey,
		Payload:        payload,
	}

	data, _ := json.Marshal(event)
	target := fmt.Sprintf("%s/topics/%s/events", serverURL, url.PathEscape(topic))

	resp, err := http.Post(target, "application/json", bytes.NewBuffer(data))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "Server returned %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}
	fmt.Printf("Published to %s -> %s\n", topic, strings.TrimSpace(string(body)))
}

func replay(serverURL, topic string, offset int64, limit int, evType, producer, traceID string) {
	limitStr := ""
	if limit > 0 {
		limitStr = strconv.Itoa(limit)
	}
	target := fmt.Sprintf("%s/topics/%s/replay%s", serverURL, url.PathEscape(topic), buildQuery(strconv.FormatInt(offset, 10), limitStr, "", evType, producer, traceID))
	resp, err := http.Get(target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fmt.Fprintf(os.Stderr, "Server returned %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		os.Exit(1)
	}

	if _, err := io.Copy(os.Stdout, resp.Body); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading stream: %v\n", err)
		os.Exit(1)
	}
}

type tailBuffer struct {
	max  int
	data []byte
}

func (tb *tailBuffer) Write(p []byte) (int, error) {
	tb.data = append(tb.data, p...)
	if len(tb.data) > tb.max {
		tb.data = tb.data[len(tb.data)-tb.max:]
	}
	return len(p), nil
}

func postEventSilent(serverURL, topic string, e events.Event) int64 {
	data, err := json.Marshal(e)
	if err != nil {
		return 0
	}
	target := fmt.Sprintf("%s/topics/%s/events", serverURL, url.PathEscape(topic))
	resp, err := http.Post(target, "application/json", bytes.NewReader(data))
	if err != nil {
		fmt.Fprintf(os.Stderr, "agentlog: failed to record event: %v\n", err)
		return 0
	}
	defer resp.Body.Close()
	var out struct {
		Offset int64 `json:"offset"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out.Offset
}

func analyzeTopic(serverURL, topic, traceID string) {
	target := fmt.Sprintf("%s/topics/%s/analyze%s", serverURL, url.PathEscape(topic), buildQuery("", "", "", "", "", traceID))
	printJSONResponse(target)
}

func recordCommand(serverURL, topic, producer, traceID string, cmdArgs []string) int {
	if traceID == "" {
		traceID = fmt.Sprintf("run-%d", time.Now().UnixMilli())
	}
	cwd, _ := os.Getwd()
	fullCmd := strings.Join(cmdArgs, " ")

	startOff := postEventSilent(serverURL, topic, events.Event{
		Producer: producer,
		Type:     "run_started",
		TraceID:  traceID,
		Payload: map[string]interface{}{
			"command": fullCmd,
			"cwd":     cwd,
		},
	})

	stdoutTail := &tailBuffer{max: 8192}
	stderrTail := &tailBuffer{max: 8192}

	cmd := exec.Command(cmdArgs[0], cmdArgs[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = io.MultiWriter(os.Stdout, stdoutTail)
	cmd.Stderr = io.MultiWriter(os.Stderr, stderrTail)

	start := time.Now()
	err := cmd.Run()
	durationMS := time.Since(start).Milliseconds()

	exitCode := 0
	evType := "run_finished"
	if err != nil {
		evType = "run_failed"
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = 1
		}
	}

	parentID := ""
	if startOff > 0 {
		parentID = strconv.FormatInt(startOff, 10)
	}
	postEventSilent(serverURL, topic, events.Event{
		Producer: producer,
		Type:     evType,
		TraceID:  traceID,
		ParentID: parentID,
		Payload: map[string]interface{}{
			"command":     fullCmd,
			"exit_code":   exitCode,
			"duration_ms": durationMS,
			"stdout_tail": string(stdoutTail.data),
			"stderr_tail": string(stderrTail.data),
		},
	})

	return exitCode
}
