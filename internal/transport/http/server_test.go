package httptransport

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Ksusha-Pushkova/trip_go/internal/config"
)

func TestServerRunAndShutdown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve address: %v", err)
	}

	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	server := NewServer(config.HTTPConfig{
		Addr:              addr,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}, handler, logger)

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()

	runErr := make(chan error, 1)
	go func() {
		runErr <- server.Run(runCtx)
	}()

	client := &http.Client{Timeout: time.Second}
	url := fmt.Sprintf("http://%s", addr)

	deadline := time.After(3 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	ready := false

	for !ready {
		select {
		case <-deadline:
			t.Fatal("server did not start in time")
		case <-ticker.C:
			resp, err := client.Get(url)
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("unexpected status code: %d", resp.StatusCode)
				}
				ready = true
			}
		}
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancelShutdown()

	if err := server.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown server: %v", err)
	}

	cancelRun()

	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run server: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestServerRunReturnsErrorWhenAddressIsOccupied(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create listener: %v", err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Errorf("failed to close listener: %v", err)
		}
	}()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	server := NewServer(config.HTTPConfig{
		Addr: listener.Addr().String(),
	}, http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {}), logger)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Run(ctx)
	}()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error when address is occupied")
		}
	case <-ctx.Done():
		t.Fatal("Run did not return after listen error")
	}
}
