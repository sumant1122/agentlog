package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/agentlog/agentlog/internal/api"
	"github.com/agentlog/agentlog/internal/broker"
	engine "github.com/agentlog/agentlog/internal/log"
	"github.com/agentlog/agentlog/internal/offsets"
	"github.com/agentlog/agentlog/internal/watcher"
)

type stringList []string

func (s *stringList) String() string { return fmt.Sprint([]string(*s)) }
func (s *stringList) Set(val string) error {
	*s = append(*s, val)
	return nil
}

func requestLogger(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		logger.Info("http_request",
			"method", r.Method,
			"path", r.URL.Path,
			"remote", r.RemoteAddr,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func main() {
	port := flag.Int("port", 8080, "port to listen on")
	dataDir := flag.String("data", "data", "data directory")
	syncWrites := flag.Bool("sync", true, "fsync topic log file after each append")
	token := flag.String("token", os.Getenv("AGENTLOG_TOKEN"), "optional bearer token for API auth (env: AGENTLOG_TOKEN)")
	watchAgents := flag.Bool("watch-agents", true, "auto-discover and tail local Claude Code, Codex, and Antigravity sessions")
	watchTopic := flag.String("watch-topic", watcher.DefaultTopic, "topic for auto-discovered agent session events")
	backfillFiles := flag.Int("backfill-files", watcher.DefaultBackfillFiles, "recent session files per agent to backfill on startup")
	backfillLines := flag.Int("backfill-lines", watcher.DefaultBackfillLines, "recent lines per backfilled session file")
	var watchDirs stringList
	flag.Var(&watchDirs, "watch-dir", "extra log folder to watch (repeatable), format: name=/path/to/dir or /path/to/dir")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	topicsDir := filepath.Join(*dataDir, "topics")
	if err := os.MkdirAll(topicsDir, 0755); err != nil {
		logger.Error("failed to create topics dir", "err", err)
		os.Exit(1)
	}

	offsetsDir := filepath.Join(*dataDir, "offsets")
	if err := os.MkdirAll(offsetsDir, 0755); err != nil {
		logger.Error("failed to create offsets dir", "err", err)
		os.Exit(1)
	}

	logEngine, err := engine.NewFileEventLog(topicsDir)
	if err != nil {
		logger.Error("failed to init log engine", "err", err)
		os.Exit(1)
	}
	logEngine.SetSyncWrites(*syncWrites)
	defer func() {
		if err := logEngine.Close(); err != nil {
			logger.Error("error closing log engine", "err", err)
		}
	}()

	offsetTracker, err := offsets.NewTracker(offsetsDir)
	if err != nil {
		logger.Error("failed to init offsets tracker", "err", err)
		os.Exit(1)
	}

	eventBroker := broker.NewBroker()

	server := api.NewServer(logEngine, eventBroker, offsetTracker)

	mux := http.NewServeMux()
	server.RegisterRoutes(mux)

	handler := requestLogger(logger, api.AuthMiddleware(*token, mux))

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *watchAgents || len(watchDirs) > 0 {
		var sources []watcher.Source
		if *watchAgents {
			sources = append(sources, watcher.DefaultSources()...)
		}
		for _, spec := range watchDirs {
			src, err := watcher.ParseCustomSource(spec)
			if err != nil {
				logger.Error("invalid -watch-dir flag", "value", spec, "err", err)
				os.Exit(1)
			}
			sources = append(sources, src)
		}
		w := watcher.New(logEngine, eventBroker, watcher.Config{
			Topic:         *watchTopic,
			BackfillFiles: *backfillFiles,
			BackfillLines: *backfillLines,
			Sources:       sources,
			Logger:        logger,
		})
		go w.Start(ctx)
		logger.Info("auto-discovery watcher enabled",
			"topic", *watchTopic,
			"sources", len(sources),
			"backfill_files", *backfillFiles,
			"backfill_lines", *backfillLines,
		)
	}

	go func() {
		<-ctx.Done()
		logger.Info("shutting down agentlog server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown error", "err", err)
		}
	}()

	logger.Info("starting agentlog server",
		"port", *port,
		"data_dir", *dataDir,
		"sync_writes", *syncWrites,
		"auth_enabled", *token != "",
	)

	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server failed", "err", err)
		os.Exit(1)
	}
}
