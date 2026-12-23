//go:build integration

// Integration tests for Client against a real RabbitMQ (docker-compose.yml
// provides one).
//
//	CELERITY_AMQP_URL (default amqp://guest:guest@localhost:5672/)
//
//	go test -tags integration .
package celerity

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var amqpURL = envOr("CELERITY_AMQP_URL", "amqp://guest:guest@localhost:5672/")

// envOr returns the environment variable key, or def when it is unset.
func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func TestClient_Connect_backendFailureLeavesClientUnconnected(t *testing.T) {
	client := NewClient(amqpURL, WithClientBackendURL("bogus://localhost"))
	t.Cleanup(func() { client.Close(context.Background()) })

	err := client.Connect() // the broker connects, the backend does not
	require.Error(t, err)

	var task *Task
	assert.NotPanics(t, func() {
		task, err = client.Publish(t.Context(), "add", PublishOptions{})
	})
	assert.Nil(t, task)
	assert.ErrorIs(t, err, ErrNotConnected)
}
