package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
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
)

func main() {
	port := flag.Int("port", 8080, "port to listen on")
	dataDir := flag.String("data", "data", "data directory")
	syncWrites := flag.Bool("sync", true, "fsync topic log file after each append")
	flag.Parse()

	topicsDir := filepath.Join(*dataDir, "topics")
	if err := os.MkdirAll(topicsDir, 0755); err != nil {
		log.Fatalf("failed to create topics dir: %v", err)
	}

	offsetsDir := filepath.Join(*dataDir, "offsets")
	if err := os.MkdirAll(offsetsDir, 0755); err != nil {
		log.Fatalf("failed to create offsets dir: %v", err)
	}

	logEngine, err := engine.NewFileEventLog(topicsDir)
	if err != nil {
		log.Fatalf("failed to init log engine: %v", err)
	}
	logEngine.SetSyncWrites(*syncWrites)
	defer func() {
		if err := logEngine.Close(); err != nil {
			log.Printf("error closing log engine: %v", err)
		}
	}()

	offsetTracker, err := offsets.NewTracker(offsetsDir)
	if err != nil {
		log.Fatalf("failed to init offsets tracker: %v", err)
	}

	eventBroker := broker.NewBroker()

	server := api.NewServer(logEngine, eventBroker, offsetTracker)

	mux := http.NewServeMux()
	server.RegisterRoutes(mux)

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Println("shutting down agentlog server...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown error: %v", err)
		}
	}()

	fmt.Printf("Starting agentlog server on :%d\n", *port)
	fmt.Printf("Data directory: %s\n", *dataDir)

	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server failed: %v", err)
	}
}
