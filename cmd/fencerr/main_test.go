package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dp2strm/pkg/models"
)

func TestRunAppSyncOnceDryRunSkipsProxyAndDiskWrites(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "fencerr.db")

	mockXC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("action") {
		case "get_vod_categories", "get_series_categories", "get_series":
			_, _ = w.Write([]byte(`[]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[{"stream_id":1,"name":"Dry Movie (2024)","year":2024,"tmdb_id":"101","container_extension":"mkv"}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockXC.Close()

	cfg := &models.Config{
		XCURL:      mockXC.URL,
		XCUser:     "u",
		XCPassword: "p",
		OutputDir:  dir,
		DBPath:     dbPath,
		Port:       1, // privileged port would fail if proxy started in dry-run mode
	}
	if err := runApp(context.Background(), cfg, true, true, 0); err != nil {
		t.Fatalf("runApp(syncOnce, dryRun) error: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty OutputDir after dry-run, found %d entries", len(entries))
	}
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("expected SQLite DB created at %s: %v", dbPath, err)
	}
}

func TestRunAppDaemonHealthzAndCleanShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	dir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "fencerr.db")
	cfg := &models.Config{
		XCURL:           "http://127.0.0.1:1",
		XCUser:          "u",
		XCPassword:      "p",
		OutputDir:       dir,
		DBPath:          dbPath,
		Port:            port,
		SkipStartupSync: true,
		SyncInterval:    time.Hour,
		TZ:              "UTC",
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- runApp(ctx, cfg, false, false, 0)
	}()

	healthURL := fmt.Sprintf("http://127.0.0.1:%d/healthz", port)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(3 * time.Second)
	healthy := false
	for time.Now().Before(deadline) {
		resp, gErr := client.Get(healthURL)
		if gErr == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				healthy = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !healthy {
		cancel()
		t.Fatalf("daemon did not become healthy on %s within 3s", healthURL)
	}

	cancel()
	select {
	case runErr := <-done:
		if runErr != nil {
			t.Fatalf("runApp daemon exited with error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runApp daemon hung during graceful shutdown")
	}
}
