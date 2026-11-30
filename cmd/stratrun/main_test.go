package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestSIGTERMWhileStdinWriterIsIdle(t *testing.T) {
	if endpoint := os.Getenv("STRATRUN_SIGNAL_TEST_REGISTRY"); endpoint != "" {
		os.Args = []string{"stratrun", "-registry-url", endpoint}
		main()
		return
	}
	ready := make(chan struct{}, 1)
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"watchlist":[]}`))
		w.(http.Flusher).Flush()
		ready <- struct{}{}
	}))
	defer registry.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSIGTERMWhileStdinWriterIsIdle$")
	cmd.Env = append(os.Environ(), "STRATRUN_SIGNAL_TEST_REGISTRY="+registry.URL)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	cmd.Stdin = reader
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case <-ready:
	case err := <-exited:
		t.Fatalf("exited before reading registry: %v", err)
	case <-ctx.Done():
		<-exited
		t.Fatal(ctx.Err())
	}
	// Keep the parent pipe open while the child settles into its read.
	time.Sleep(100 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		cancel()
		<-exited
		t.Fatal(err)
	}
	if err := <-exited; err != nil {
		t.Fatalf("idle reader did not exit normally: %v", err)
	}
}
