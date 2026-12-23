package celerity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/kgantsov/celerity/internal/broker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestClient_Publish(t *testing.T) {
	tests := []struct {
		name        string
		taskName    string
		opts        PublishOptions
		publishErr  error
		wantErr     bool
		wantQueue   string
		wantTaskHdr string
		wantArgs    []any
		wantKwargs  map[string]any
	}{
		{
			name:     "explicit queue and task ID",
			taskName: "hello.add",
			opts: PublishOptions{
				Queue:  "myqueue",
				Args:   []any{5, 3},
				TaskID: "abc-123",
			},
			wantQueue:   "myqueue",
			wantTaskHdr: "hello.add",
			wantArgs:    []any{float64(5), float64(3)},
		},
		{
			name:        "empty queue defaults to celery",
			taskName:    "hello.add",
			opts:        PublishOptions{Args: []any{1}},
			wantQueue:   "celery",
			wantTaskHdr: "hello.add",
			wantArgs:    []any{float64(1)},
		},
		{
			name:     "kwargs only",
			taskName: "hello.greet",
			opts: PublishOptions{
				Kwargs: map[string]any{"name": "world"},
			},
			wantQueue:   "celery",
			wantTaskHdr: "hello.greet",
			wantKwargs:  map[string]any{"name": "world"},
		},
		{
			name:        "no args or kwargs",
			taskName:    "hello.ping",
			opts:        PublishOptions{},
			wantQueue:   "celery",
			wantTaskHdr: "hello.ping",
		},
		{
			name:       "publisher error propagates",
			taskName:   "hello.add",
			opts:       PublishOptions{},
			publishErr: errors.New("connection lost"),
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &broker.MockPublisher{}

			var captured *broker.RawMessage
			pub.On("PublishMessage", mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					captured = args.Get(1).(*broker.RawMessage)
				}).
				Return(tt.publishErr)

			client := NewClient("amqp://localhost")
			client.publisher = pub

			task, err := client.Publish(context.Background(), tt.taskName, tt.opts)

			if tt.wantErr {
				require.Error(t, err)
				pub.AssertExpectations(t)
				return
			}

			require.NoError(t, err)
			assert.NotEmpty(t, task.ID)
			if tt.opts.TaskID != "" {
				assert.Equal(t, tt.opts.TaskID, task.ID)
			}

			require.NotNil(t, captured)
			assert.Equal(t, tt.wantQueue, captured.Queue)
			assert.Equal(t, tt.wantTaskHdr, captured.Headers["task"])
			assert.Equal(t, task.ID, captured.Headers["id"])
			assert.Equal(t, "py", captured.Headers["lang"])
			assert.Equal(t, task.ID, captured.Headers["root_id"])
			assert.NotEmpty(t, captured.Headers["origin"])
			assert.Equal(t, "utf-8", captured.ContentEncoding)
			assert.Equal(t, task.ID, captured.CorrelationID)

			var raw []json.RawMessage
			require.NoError(t, json.Unmarshal(captured.Body, &raw))
			require.GreaterOrEqual(t, len(raw), 2)
			var args []any
			var kwargs map[string]any
			require.NoError(t, json.Unmarshal(raw[0], &args))
			require.NoError(t, json.Unmarshal(raw[1], &kwargs))
			if tt.wantArgs != nil {
				assert.Equal(t, tt.wantArgs, args)
			}
			if tt.wantKwargs != nil {
				assert.Equal(t, tt.wantKwargs, kwargs)
			}

			pub.AssertExpectations(t)
		})
	}
}

func TestClient_Connect_unsupportedScheme(t *testing.T) {
	client := NewClient("redis://localhost:6379")
	err := client.Connect()
	require.Error(t, err)
	assert.Contains(t, err.Error(), `unsupported broker scheme "redis"`)
}

func TestClient_Connect_invalidURL(t *testing.T) {
	client := NewClient("://bad-url")
	err := client.Connect()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid broker URL")
}

func TestClient_Publish_generatesUniqueIDs(t *testing.T) {
	pub := &broker.MockPublisher{}
	pub.On("PublishMessage", mock.Anything, mock.Anything).Return(nil)

	client := NewClient("amqp://localhost")
	client.publisher = pub
	ctx := context.Background()

	task1, err := client.Publish(ctx, "task", PublishOptions{})
	require.NoError(t, err)
	task2, err := client.Publish(ctx, "task", PublishOptions{})
	require.NoError(t, err)

	assert.NotEmpty(t, task1.ID)
	assert.NotEmpty(t, task2.ID)
	assert.NotEqual(t, task1.ID, task2.ID)
}

func TestClient_brokerConfig_declareQueues(t *testing.T) {
	cfg, err := NewClient("amqp://localhost").brokerConfig()
	require.NoError(t, err)
	assert.True(t, cfg.DeclareQueues, "on by default, like Celery")

	cfg, err = NewClient("amqp://localhost", WithClientDeclareQueues(false)).brokerConfig()
	require.NoError(t, err)
	assert.False(t, cfg.DeclareQueues)
}

func TestClient_brokerConfig_queueTypes(t *testing.T) {
	client := NewClient(
		"amqp://localhost",
		WithClientQueueType(QueueTypeQuorum),
		WithClientQueueTypeFor("legacy", QueueTypeClassic),
		WithClientQueueTypeFor("events", QueueTypeStream),
	)

	cfg, err := client.brokerConfig()
	require.NoError(t, err)

	assert.True(t, cfg.DeclareQueues)
	assert.Equal(t, "quorum", cfg.QueueType)
	assert.Equal(t, map[string]string{"legacy": "classic", "events": "stream"}, cfg.QueueTypes)
}

func TestClient_brokerConfig_maxMessageSize(t *testing.T) {
	tests := []struct {
		name string
		opts []ClientOption
		want int
	}{
		{"RabbitMQ 4's default", nil, 16 << 20},
		{"custom", []ClientOption{WithClientMaxMessageSize(128 << 20)}, 128 << 20},
		{"off", []ClientOption{WithClientMaxMessageSize(0)}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := NewClient("amqp://localhost", tt.opts...).brokerConfig()
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.MaxMessageSize)
		})
	}
}

func TestClient_brokerConfig_queueTypeForLastWins(t *testing.T) {
	client := NewClient(
		"amqp://localhost",
		WithClientQueueTypeFor("jobs", QueueTypeStream),
		WithClientQueueTypeFor("jobs", QueueTypeQuorum),
	)

	cfg, err := client.brokerConfig()
	require.NoError(t, err)

	assert.Equal(t, map[string]string{"jobs": "quorum"}, cfg.QueueTypes)
}

func TestClient_Connect_invalidQueueType(t *testing.T) {
	tests := []struct {
		name    string
		opt     ClientOption
		wantErr string
	}{
		{"client-wide", WithClientQueueType("durable"), `invalid queue type "durable"`},
		{"per queue", WithClientQueueTypeFor("jobs", "lazy"), `queue "jobs": invalid queue type "lazy"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The port is unused: the type is rejected before dialing.
			err := NewClient("amqp://127.0.0.1:1/", tt.opt).Connect()
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestClient_Publish_passesContext(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	pub := &broker.MockPublisher{}
	pub.On("PublishMessage", ctx, mock.Anything).Return(nil)

	client := NewClient("amqp://localhost")
	client.publisher = pub

	_, err := client.Publish(ctx, "task", PublishOptions{})
	require.NoError(t, err)
	pub.AssertExpectations(t)
}

func TestClient_Publish_beforeConnect(t *testing.T) {
	_, err := NewClient("amqp://localhost").Publish(context.Background(), "task", PublishOptions{})

	assert.ErrorIs(t, err, ErrNotConnected)
}

func TestClient_Publish_brokerErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"closed", broker.ErrClosed, ErrClosed},
		{"reconnecting", broker.ErrNotConnected, ErrNotConnected},
		{"blocked", broker.ErrBlocked, ErrBlocked},
		{"too large", fmt.Errorf("publish to %q: %w", "celery", broker.ErrMessageTooLarge), ErrMessageTooLarge},
		{"not confirmed", fmt.Errorf("publish to %q: %w", "celery", broker.ErrNotConfirmed), ErrNotConfirmed},
		{"deadline", context.DeadlineExceeded, context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &broker.MockPublisher{}
			pub.On("PublishMessage", mock.Anything, mock.Anything).Return(tt.err)
			client := NewClient("amqp://localhost")
			client.publisher = pub

			_, err := client.Publish(context.Background(), "task", PublishOptions{})

			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestClient_Publish_queueDeclareError(t *testing.T) {
	tests := []struct {
		name     string
		code     int
		wantHint string
	}{
		{"precondition failed", amqp.PreconditionFailed, "WithClientQueueType"},
		{"access refused", amqp.AccessRefused, "configure permission"},
		{"other", amqp.NotFound, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cause := &amqp.Error{Code: tt.code, Reason: "refused", Server: true}
			pub := &broker.MockPublisher{}
			pub.On("PublishMessage", mock.Anything, mock.Anything).
				Return(&broker.QueueDeclareError{Queue: "jobs", Err: cause})
			client := NewClient("amqp://localhost")
			client.publisher = pub

			_, err := client.Publish(context.Background(), "task", PublishOptions{Queue: "jobs"})

			var declErr *QueueDeclareError
			require.ErrorAs(t, err, &declErr)
			assert.Equal(t, "jobs", declErr.Queue)
			assert.ErrorIs(t, err, cause)
			if tt.wantHint == "" {
				assert.NotContains(t, err.Error(), "WithClientDeclareQueues")
			} else {
				assert.Contains(t, err.Error(), tt.wantHint)
				assert.Contains(t, err.Error(), "WithClientDeclareQueues(false)")
			}
		})
	}
}

func TestClient_brokerConfig_publisherConfirms(t *testing.T) {
	cfg, err := NewClient("amqp://localhost").brokerConfig()
	require.NoError(t, err)
	assert.False(t, cfg.PublisherConfirms, "off by default")

	cfg, err = NewClient("amqp://localhost", WithClientPublisherConfirms(true)).brokerConfig()
	require.NoError(t, err)
	assert.True(t, cfg.PublisherConfirms)
}
