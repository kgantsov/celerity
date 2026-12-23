package backend

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/task"
	"github.com/stretchr/testify/assert"
)

// ResultKey must stay ReplyTo for the AMQP backend: SetResult publishes
// with routing key = ResultKey, and a real rpc://-style Celery client only
// consumes from the reply queue it declared itself, named by ReplyTo (its
// thread_oid) — not by the task/correlation id.
func TestRabbitMQBackend_ResultKey(t *testing.T) {
	b := &RabbitMQBackend{}

	assert.Equal(t, "reply-queue", b.ResultKey(&task.Task{
		ID: "task-1", CorrelationId: "task-1", ReplyTo: "reply-queue",
	}))
	assert.Equal(t, "", b.ResultKey(&task.Task{
		ID: "task-1", CorrelationId: "task-1", ReplyTo: "",
	}))
}

func TestRabbitMQBackend_PrepareResult_notConnected(t *testing.T) {
	b := NewRabbitMQBackend(context.Background(), "amqp://127.0.0.1:1/", slog.Default())
	t.Cleanup(func() { b.Close(context.Background()) })

	err := b.PrepareResult(context.Background(), "reply-q", time.Minute)

	assert.ErrorIs(t, err, broker.ErrNotConnected)
}

func TestRabbitMQBackend_PrepareResult_afterClose(t *testing.T) {
	b := NewRabbitMQBackend(context.Background(), "amqp://127.0.0.1:1/", slog.Default())
	b.Close(context.Background())

	err := b.PrepareResult(context.Background(), "reply-q", time.Minute)

	assert.ErrorIs(t, err, broker.ErrClosed)
}
