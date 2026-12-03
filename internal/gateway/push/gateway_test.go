package push

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestSendPositionRequestSuccess(t *testing.T) {
	recipientID := uuid.New()
	tripID := uuid.New()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}

		if r.URL.Path != "/api/v1/push" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected Content-Type")
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}

		if !strings.Contains(string(body), recipientID.String()) {
			t.Errorf("recipient_id is missing from request")
		}

		if !strings.Contains(string(body), tripID.String()) {
			t.Errorf("trip_id is missing from request")
		}

		if !strings.Contains(string(body), "REQUEST_POSITION") {
			t.Errorf("request kind is missing")
		}

		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	gateway := NewGateway(server.URL, time.Second)
	defer gateway.Close()

	err := gateway.SendPositionRequest(context.Background(), recipientID, tripID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendPositionRequestHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	gateway := NewGateway(server.URL, time.Second)
	defer gateway.Close()

	err := gateway.SendPositionRequest(context.Background(), uuid.New(), uuid.New())

	if err == nil {
		t.Fatal("expected HTTP error")
	}

	if !strings.Contains(err.Error(), "503") {
		t.Errorf("expected status 503 in error, got: %v", err)
	}

	if !strings.Contains(err.Error(), "service unavailable") {
		t.Errorf("expected response body in error, got: %v", err)
	}
}

func TestSendPositionRequestTransportError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	server.Close()

	gateway := NewGateway(server.URL, time.Second)
	defer gateway.Close()

	err := gateway.SendPositionRequest(context.Background(), uuid.New(), uuid.New())

	if err == nil {
		t.Fatal("expected transport error")
	}

	if !strings.Contains(err.Error(), "send push request") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestSendPositionRequestContextCancellation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
	}))
	defer server.Close()

	gateway := NewGateway(server.URL, 5*time.Second)
	defer gateway.Close()

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- gateway.SendPositionRequest(ctx, uuid.New(), uuid.New())
	}()

	<-started
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected cancellation error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request did not stop after context cancellation")
	}

	close(release)
}

func TestGatewayClose(t *testing.T) {
	gateway := NewGateway("http://localhost", time.Second)

	gateway.Close()
}

func TestSendPositionRequestErrorIsReturned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	gateway := NewGateway(server.URL, time.Second)
	defer gateway.Close()

	err := gateway.SendPositionRequest(context.Background(), uuid.New(), uuid.New())

	if err == nil {
		t.Fatal("expected error")
	}

	if errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected context cancellation: %v", err)
	}
}

func TestSendPositionRequestTimeout(t *testing.T) {
	release := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)

	gateway := NewGateway(server.URL, 50*time.Millisecond)
	defer gateway.Close()

	err := gateway.SendPositionRequest(
		context.Background(),
		uuid.New(),
		uuid.New(),
	)

	if err == nil {
		t.Fatal("expected timeout error")
	}

	if !strings.Contains(err.Error(), "Client.Timeout") &&
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout error, got: %v", err)
	}
}
