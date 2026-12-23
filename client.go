package celerity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	neturl "net/url"
	"time"

	"github.com/google/uuid"
	"github.com/kgantsov/celerity/internal/backend"
	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/protocol/celery"
	"github.com/kgantsov/celerity/internal/redact"
	internaltask "github.com/kgantsov/celerity/internal/task"
	"github.com/kgantsov/celerity/internal/taskctx"
)

// PublishOptions controls how a task is enqueued.
type PublishOptions struct {
	// Queue is the destination queue. Defaults to "celery" if empty.
	Queue string
	// Args are positional arguments passed to the task handler.
	Args []any
	// Kwargs are keyword arguments passed to the task handler.
	Kwargs map[string]any
	// TaskID is the Celery task ID. A UUID is generated when empty.
	TaskID string
	// ReplyTo is the queue the worker should publish the result to.
	// When a backend URL is configured it defaults to the task ID.
	ReplyTo string
	// Headers are custom message headers, such as "__metadata__", that the
	// worker's handler can read (CurrentTask in Go, self.request in Python).
	// Values must be types AMQP can carry: strings, numbers, bools, nil,
	// []any, map[string]any (amqp.Table), time.Time, []byte. They override
	// headers propagated with WithClientPropagateHeaders. A name Celery's
	// protocol uses itself, such as "id" or "retries", is refused.
	Headers map[string]any
}

// Task is returned by Publish and carries enough context to fetch the result.
type Task struct {
	ID      string
	backend backend.Backend
}

// Client publishes tasks to a broker. It does not consume any queues.
// Create one with NewClient, call Connect, Publish tasks, then Close.
type Client struct {
	brokerURL         string
	backendURL        string
	declareQueues     bool
	publisherConfirms bool
	maxMessageSize    int
	propagateHeaders  []string
	queueType         QueueType
	queueTypes        map[string]QueueType
	publisher         broker.Publisher
	backend           backend.Backend
	proto             celery.Protocol
	logger            *slog.Logger
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithClientLogger sets the logger used by the Client.
func WithClientLogger(logger *slog.Logger) ClientOption {
	return func(c *Client) {
		c.logger = logger
	}
}

// WithClientBackendURL sets the result backend URL. The connection is established in Connect.
func WithClientBackendURL(backendURL string) ClientOption {
	return func(c *Client) {
		c.backendURL = backendURL
	}
}

// WithClientDeclareQueues controls whether Publish declares the destination
// queue (durable, not auto-delete) before the first publish to it, as Python
// Celery's producer does. It is on by default. Turn it off when the queue is
// declared elsewhere with arguments a declare would conflict with
// (e.g. x-max-priority).
func WithClientDeclareQueues(declare bool) ClientOption {
	return func(c *Client) {
		c.declareQueues = declare
	}
}

// WithClientPublisherConfirms turns on RabbitMQ publisher confirms: Publish
// returns only once RabbitMQ has taken responsibility for the task, and
// ErrNotConfirmed when it has not. It costs a round trip per publish, which
// concurrent publishes overlap. It is off by default.
//
// A confirm does not mean a queue received the task: RabbitMQ also confirms
// a message no queue was bound to receive. Leave WithClientDeclareQueues on
// so that the destination queue exists.
func WithClientPublisherConfirms(confirms bool) ClientOption {
	return func(c *Client) {
		c.publisherConfirms = confirms
	}
}

// WithClientPropagateHeaders makes Publish copy the named headers from the
// task running in its ctx, when called from a task handler, into the task it
// publishes, the way Python services carry a request context such as
// "__metadata__" from task to task with Celery signals. A header the running
// task did not arrive with is skipped, and PublishOptions.Headers overrides a
// propagated one. Connect refuses a name Celery's protocol uses itself; the
// lineage headers root_id and parent_id are set without this option.
func WithClientPropagateHeaders(names ...string) ClientOption {
	return func(c *Client) {
		c.propagateHeaders = append(c.propagateHeaders, names...)
	}
}

// DefaultMaxMessageSize is the default for WithClientMaxMessageSize: 16 MiB,
// RabbitMQ's default max_message_size since RabbitMQ 4.0.
const DefaultMaxMessageSize = 16 << 20

// WithClientMaxMessageSize sets the largest message body, in bytes, that
// Publish sends; a larger one fails with ErrMessageTooLarge without being
// sent. RabbitMQ rejects a message over its max_message_size by closing the
// channel, and without publisher confirms that drops the message silently,
// along with other publishes sent on the shared channel before the client
// notices. Match the server's max_message_size: the default,
// DefaultMaxMessageSize, is RabbitMQ 4's default, and 3.x defaults to
// 128 MiB. Zero or less turns the check off.
func WithClientMaxMessageSize(bytes int) ClientOption {
	return func(c *Client) {
		c.maxMessageSize = bytes
	}
}

// QueueType is a RabbitMQ queue type, used when the client declares a queue.
type QueueType string

const (
	// QueueTypeClassic declares the queue without an x-queue-type argument,
	// as Celery does for classic queues. That matches a queue declared with
	// no arguments, and gets the vhost's default type for a new queue
	// (classic unless the vhost says otherwise). It is the default.
	QueueTypeClassic QueueType = broker.QueueTypeClassic
	// QueueTypeQuorum declares a replicated quorum queue
	// (x-queue-type: quorum). The Python equivalents are Celery's
	// task_default_queue_type = "quorum" for the default queue and
	// task_create_missing_queue_type = "quorum" for queues created on demand.
	QueueTypeQuorum QueueType = broker.QueueTypeQuorum
	// QueueTypeStream declares a stream (x-queue-type: stream). Python
	// Celery workers cannot consume streams; use it only for consumers that
	// can.
	QueueTypeStream QueueType = broker.QueueTypeStream
)

// WithClientQueueType sets the type of the queues the client declares
// (see WithClientDeclareQueues). The default is QueueTypeClassic. It must
// match the type of a queue that already exists, or RabbitMQ refuses the
// declare and Publish returns an error. Connect rejects an unknown type.
func WithClientQueueType(t QueueType) ClientOption {
	return func(c *Client) {
		c.queueType = t
	}
}

// WithClientQueueTypeFor sets the type for one queue, overriding
// WithClientQueueType for it; for example while queues move from classic to
// quorum one at a time. Give it once per queue; if a queue is given more than
// once, the last type wins.
func WithClientQueueTypeFor(queue string, t QueueType) ClientOption {
	return func(c *Client) {
		if c.queueTypes == nil {
			c.queueTypes = make(map[string]QueueType)
		}
		c.queueTypes[queue] = t
	}
}

// NewClient creates a Client that will publish to brokerURL.
// The URL scheme determines the broker implementation (e.g. amqp://).
// Call Connect before Publish and Close when done.
func NewClient(brokerURL string, opts ...ClientOption) *Client {
	c := &Client{
		brokerURL:      brokerURL,
		declareQueues:  true,
		maxMessageSize: DefaultMaxMessageSize,
		logger:         slog.Default(),
	}
	for _, opt := range opts {
		opt(c)
	}
	c.proto, _ = celery.NewProtocol(c.logger.With("component", "protocol"), "2.0")
	return c
}

// Connect establishes the broker and (if configured) backend connections.
// Must be called before Publish.
func (c *Client) Connect() error {
	for _, k := range c.propagateHeaders {
		if celery.IsCeleryHeader(k) {
			return fmt.Errorf("cannot propagate header %q: Celery's protocol sets it", k)
		}
	}
	cfg, err := c.brokerConfig()
	if err != nil {
		return err
	}
	pub, err := newPublisherForURL(cfg, c.logger)
	if err != nil {
		return err
	}

	if c.backendURL != "" {
		b, err := newBackendForURL(
			context.Background(),
			c.logger.With("component", "backend"),
			broker.BackendConfig{URL: c.backendURL},
		)
		if err != nil {
			pub.Close(context.Background())
			return fmt.Errorf("connect to backend: %w", err)
		}
		c.backend = b
	} else {
		c.backend = noopBackend{}
	}
	// Set only once both are connected: Publish takes a nil publisher for
	// not connected, and must not run with a publisher but no backend.
	c.publisher = pub
	return nil
}

// GetResult waits for the result of t and unmarshals it into T.
// Requires WithClientBackendURL to have been set when creating the client.
func GetResult[T any](ctx context.Context, t *Task) (T, error) {
	return backend.NewAsyncResult[T](t.ID, t.backend).Get(ctx)
}

// Close tears down the broker and backend connections.
// ctx bounds how long Close will wait; pass a context.WithTimeout to cap
// the wait and force shutdown if something is stuck.
func (c *Client) Close(ctx context.Context) {
	if c.publisher != nil {
		c.publisher.Close(ctx)
	}
	if c.backend != nil {
		c.backend.Close(ctx)
	}
}

// Publish enqueues taskName and returns a Task that can be used to fetch the
// result. It returns by ctx's deadline even when the network is stuck, and
// fails fast where it can: ErrNotConnected before Connect or while
// reconnecting, ErrBlocked while RabbitMQ blocks the connection (memory or
// disk alarm), ErrClosed after Close, ErrMessageTooLarge for a message over
// WithClientMaxMessageSize, and a *QueueDeclareError when declaring the queue
// fails. A ctx error means the task may or may not have been
// published; with WithClientPublisherConfirms, ErrNotConfirmed means the same.
// Pass a ctx with a deadline if Publish must return promptly.
func (c *Client) Publish(
	ctx context.Context, taskName string, opts PublishOptions,
) (*Task, error) {
	headers, err := c.taskHeaders(ctx, opts.Headers)
	if err != nil {
		return nil, err
	}
	if c.publisher == nil {
		return nil, ErrNotConnected
	}
	taskID := opts.TaskID
	if taskID == "" {
		taskID = uuid.NewString()
	}
	queue := opts.Queue
	if queue == "" {
		queue = "celery"
	}

	t := &internaltask.Task{
		ID:            taskID,
		Task:          taskName,
		QueueName:     queue,
		Args:          opts.Args,
		Kwargs:        opts.Kwargs,
		ReplyTo:       opts.ReplyTo,
		CorrelationId: taskID,
		Headers:       headers,
	}
	if t.ReplyTo == "" && c.backendURL != "" {
		t.ReplyTo = taskID
	}

	if t.ReplyTo != "" {
		if err := c.backend.PrepareResult(ctx, t.ReplyTo, 24*time.Hour); err != nil {
			return nil, fmt.Errorf("prepare result queue: %w", err)
		}
	}

	raw, err := c.proto.ToRawMessage(t)
	if err != nil {
		return nil, fmt.Errorf("serialize task: %w", err)
	}

	if err := c.publisher.PublishMessage(ctx, raw); err != nil {
		if declErr, ok := errors.AsType[*broker.QueueDeclareError](err); ok {
			err = &QueueDeclareError{Queue: declErr.Queue, Err: declErr.Err}
		}
		return nil, fmt.Errorf("publish task: %w", err)
	}

	c.logger.InfoContext(
		ctx, "task published", "task", taskName, "id", taskID, "queue", queue,
	)
	return &Task{ID: taskID, backend: c.backend}, nil
}

// taskHeaders returns the headers, besides Celery's own, of a task published
// with ctx: the lineage of the task running in ctx (a task published from a
// handler is that task's child, as in Celery) and the headers propagated
// from it, then custom. Nil when there are none.
func (c *Client) taskHeaders(ctx context.Context, custom map[string]any) (map[string]any, error) {
	for k := range custom {
		if celery.IsCeleryHeader(k) {
			return nil, fmt.Errorf("cannot set header %q: Celery's protocol sets it", k)
		}
	}
	parent, inTask := taskctx.From(ctx)
	if !inTask && len(custom) == 0 {
		return nil, nil
	}
	headers := make(map[string]any, len(custom)+len(c.propagateHeaders)+2)
	if inTask {
		for _, k := range c.propagateHeaders {
			if v, ok := parent.Headers[k]; ok {
				headers[k] = v
			}
		}
		rootID := parent.RootID
		if rootID == "" {
			rootID = parent.ID
		}
		headers["root_id"] = rootID
		headers["parent_id"] = parent.ID
	}
	maps.Copy(headers, custom)
	return headers, nil
}

// brokerConfig builds the publisher's broker config from the client options,
// rejecting unknown queue types.
func (c *Client) brokerConfig() (broker.BrokerConfig, error) {
	cfg := broker.BrokerConfig{
		URL:               c.brokerURL,
		DeclareQueues:     c.declareQueues,
		QueueType:         string(c.queueType),
		PublisherConfirms: c.publisherConfirms,
		MaxMessageSize:    c.maxMessageSize,
	}
	if err := broker.ValidateQueueType(cfg.QueueType); err != nil {
		return cfg, err
	}
	if len(c.queueTypes) > 0 {
		cfg.QueueTypes = make(map[string]string, len(c.queueTypes))
		for q, t := range c.queueTypes {
			if err := broker.ValidateQueueType(string(t)); err != nil {
				return cfg, fmt.Errorf("queue %q: %w", q, err)
			}
			cfg.QueueTypes[q] = string(t)
		}
	}
	return cfg, nil
}

// newPublisherForURL creates a publish-only broker connection for cfg.URL.
func newPublisherForURL(cfg broker.BrokerConfig, logger *slog.Logger) (broker.Publisher, error) {
	u, err := neturl.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid broker URL: %w", redact.Err(err))
	}
	switch u.Scheme {
	case "amqp", "amqps":
		b := broker.NewRabbitMQBroker(
			context.Background(),
			logger,
			cfg,
		)
		if err := b.Connect(); err != nil {
			return nil, fmt.Errorf("connect to broker: %w", err)
		}
		return b, nil
	default:
		return nil, fmt.Errorf("unsupported broker scheme %q", u.Scheme)
	}
}
