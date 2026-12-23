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
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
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

// A message as iconik's Python services send it, with a request context in
// __metadata__, reaches a Go worker whose handler publishes a child task: the
// child carries the same __metadata__, as it arrived, and the right lineage,
// after a real round trip through RabbitMQ in both directions.
func TestCelerity_childTaskCarriesRequestContext(t *testing.T) {
	admin, err := amqp.Dial(amqpURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	ch, err := admin.Channel()
	require.NoError(t, err)
	parentQ, childQ := "celerity-it-"+uuid.NewString(), "celerity-it-"+uuid.NewString()
	for _, q := range []string{parentQ, childQ} {
		_, err := ch.QueueDeclare(q, true, false, false, false, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = ch.QueueDelete(q, false, false, false) })
	}

	client := NewClient(amqpURL, WithClientPropagateHeaders("__metadata__"))
	require.NoError(t, client.Connect())
	t.Cleanup(func() { client.Close(context.Background()) })

	published := make(chan error, 1)
	worker := NewCelerity(amqpURL, []string{parentQ}, WithWorkers(1))
	require.NoError(t, worker.RegisterTask("tasks.parent", func(ctx context.Context) error {
		_, err := client.Publish(ctx, "tasks.child", PublishOptions{Queue: childQ})
		published <- err
		return err
	}, []string{}))
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		worker.Stop(stopCtx)
	})

	metadata := amqp.Table{
		"request_id": "req-1",
		"user":       amqp.Table{"id": "u-1", "system_domain_id": "d-1"},
		"roles":      []any{"admin", "editor"},
	}
	require.NoError(t, ch.PublishWithContext(t.Context(), "", parentQ, false, false, amqp.Publishing{
		ContentType:     "application/json",
		ContentEncoding: "utf-8",
		Headers: amqp.Table{
			"lang": "py", "task": "tasks.parent", "id": "parent-id",
			"root_id": "root-id", "parent_id": nil, "retries": int32(0),
			"__metadata__": metadata,
		},
		Body: []byte(`[[], {}, {"callbacks": null, "errbacks": null, "chain": null, "chord": null}]`),
	}))

	select {
	case err := <-published:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the handler did not run")
	}
	var child amqp.Delivery
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		msg, ok, err := ch.Get(childQ, true)
		require.NoError(c, err)
		require.True(c, ok, "no child message yet")
		child = msg
	}, 5*time.Second, 50*time.Millisecond)

	assert.Equal(t, metadata, child.Headers["__metadata__"])
	assert.Equal(t, "root-id", child.Headers["root_id"])
	assert.Equal(t, "parent-id", child.Headers["parent_id"])
	assert.Equal(t, "tasks.child", child.Headers["task"])
}
