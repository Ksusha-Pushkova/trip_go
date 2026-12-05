// Package push provides an HTTP client for the Push Service.
package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Gateway is an interface for sending push notifications.
type Gateway interface {
	// SendPositionRequest sends a request to the driver to provide current coordinates.
	SendPositionRequest(ctx context.Context, recipientID, tripID uuid.UUID) error
	Close()
}

// httpGateway implements Gateway using HTTP.
type httpGateway struct {
	client  *http.Client
	baseURL string
}

// NewGateway creates a new HTTP gateway for the Push Service.
func NewGateway(baseURL string, timeout time.Duration) Gateway {
	return &httpGateway{
		client: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
		baseURL: baseURL,
	}
}

// Request defines the JSON body for the Push Service request.
type Request struct {
	RequestID   string            `json:"request_id"`
	RecipientID uuid.UUID         `json:"recipient_id"`
	Kind        string            `json:"kind"`
	Data        map[string]string `json:"data"`
}

// SendPositionRequest sends a request to the driver to provide current coordinates.
func (g *httpGateway) SendPositionRequest(ctx context.Context, recipientID, tripID uuid.UUID) error {
	reqBody := Request{
		RequestID:   uuid.New().String(),
		RecipientID: recipientID,
		Kind:        "REQUEST_POSITION",
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	}

	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("marshal push request: %w", err)
	}

	url := strings.TrimRight(g.baseURL, "/") + "/api/v1/push"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("create push request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("send push request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("push service returned status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

func (g *httpGateway) Close() {
	g.client.CloseIdleConnections()
}
