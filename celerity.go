package celerity

import (
	"context"
	"fmt"
	"log/slog"
	neturl "net/url"
	"sync"

	"github.com/kgantsov/celerity/internal/backend"
	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/ctxlog"
	"github.com/kgantsov/celerity/internal/protocol/celery"
	"github.com/kgantsov/celerity/internal/redact"
	"github.com/kgantsov/celerity/internal/registry"
	"github.com/kgantsov/celerity/internal/taskctx"
	"github.com/kgantsov/celerity/internal/worker"
)

// Logger returns the task-scoped logger from ctx. Inside a task handler,
// this logger automatically carries the task name and ID as structured fields.
// Falls back to slog.Default() when called outside a task.
func Logger(ctx context.Context) *slog.Logger {
	return ctxlog.From(ctx)
}

// TaskInfo describes the task a handler is running: its ID, name, queue,
// retry count, lineage (RootID, ParentID) and every header of the message it
// arrived in. Header values are as the AMQP library decoded them: a Python
// dict arrives as amqp.Table (map[string]any), a list as []any, an int as
// one of int8 to int64.
type TaskInfo = taskctx.Info

// CurrentTask returns the task running in ctx, as given to a task handler
// that takes a context.Context first, and false outside a task handler. Its
// Headers are a copy, free to change. Pass the same ctx to Client.Publish to
// publish a child task: see WithClientPropagateHeaders.
func CurrentTask(ctx context.Context) (TaskInfo, bool) {
	return taskctx.From(ctx)
}

type Config struct {
	Logger  *slog.Logger
	Broker  broker.BrokerConfig
	Backend broker.BackendConfig
	Worker  worker.WorkerConfig
}

type Celerity struct {
	broker       broker.Broker
	backend      backend.Backend
	dispatcher   *worker.Dispatcher
	registry     *registry.TaskRegistry
	config       Config
	wg           sync.WaitGroup
	protoVersion string
	proto        celery.Protocol
}

// Option defines a function type that modifies the Server config
type Option func(*Celerity)

// WithWorkers sets the number of workers for the Celerity server
func WithWorkers(workers int) Option {
	return func(s *Celerity) {
		s.config.Worker.Count = workers
	}
}

// WithPrefetchCount sets the prefetch count for the Celerity server
func WithPrefetchCount(prefetchCount int) Option {
	return func(s *Celerity) {
		s.config.Broker.PrefetchCount = prefetchCount
	}
}

// WithAcksLate sets the acksLate option for the Celerity server
func WithAcksLate(acksLate bool) Option {
	return func(s *Celerity) {
		s.config.Worker.AcksLate = acksLate
	}
}

// WithLogger sets the logger for the Celerity server
func WithLogger(logger *slog.Logger) Option {
	return func(s *Celerity) {
		s.config.Logger = logger
	}
}

// WithBackendURL sets the backend URL for the Celerity server
func WithBackendURL(backendURL string) Option {
	return func(s *Celerity) {
		s.config.Backend.URL = backendURL
	}
}

// WithPublisherConfirms turns on RabbitMQ publisher confirms for the tasks
// the worker republishes to retry them: a republish counts as done only once
// RabbitMQ confirms it, and an unconfirmed one is tried again like any
// failed republish (see the README's Retries section). It is off by default.
func WithPublisherConfirms(confirms bool) Option {
	return func(s *Celerity) {
		s.config.Broker.PublisherConfirms = confirms
	}
}

// NewCelerity creates a new Celerity server with the given broker URL, queues,
// and optional configurations.
func NewCelerity(brokerURL string, queues []string, opts ...Option) *Celerity {
	server := &Celerity{
		config: Config{
			Broker: broker.BrokerConfig{
				URL:           brokerURL,
				Queues:        queues,
				PrefetchCount: 5, // default prefetch count
			},
			Worker: worker.WorkerConfig{
				Count:    5,
				AcksLate: false,
			},
		},
		protoVersion: "2.0",
	}

	// Apply any provided options
	for _, opt := range opts {
		opt(server)
	}

	if server.config.Logger == nil {
		server.config.Logger = slog.Default()
	}

	server.registry = registry.NewTaskRegistry(server.config.Logger.With("component", "registry"))

	proto, _ := celery.NewProtocol(
		server.config.Logger.With("component", "protocol"), server.protoVersion,
	)
	server.proto = proto

	return server
}

// Start launches the broker, dispatcher and the task processing loop. All of
// them respect ctx: canceling it (e.g. via signal.NotifyContext on Ctrl+C)
// will cause every component to begin shutting down on its own, without
// requiring Stop() to be called. Call Stop() afterwards to wait for that
// shutdown to complete (with a bound on how long to wait).
func (c *Celerity) Start(ctx context.Context) error {
	JobQueue := make(chan worker.Job)

	if c.broker == nil {
		broker, err := newBrokerForURL(
			ctx,
			c.config.Logger.With("component", "broker"),
			c.config.Broker,
		)
		if err != nil {
			return fmt.Errorf("failed to create broker: %w", err)
		}
		c.broker = broker
	}

	if c.config.Backend.URL == "" {
		c.backend = noopBackend{}
	} else {
		b, err := newBackendForURL(
			ctx,
			c.config.Logger.With("component", "backend"),
			c.config.Backend,
		)
		if err != nil {
			return fmt.Errorf("failed to create backend: %w", err)
		}
		c.backend = b
	}

	// Start the broker background routines
	c.broker.Start()

	c.dispatcher = worker.NewDispatcher(
		c.config.Logger.With("component", "dispatcher"),
		c.registry,
		JobQueue,
		c.config.Worker,
		c.broker,
		c.backend,
		c.proto,
	)
	c.dispatcher.Run(ctx)

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		var jobWg sync.WaitGroup
		defer jobWg.Wait()
		for {
			t, err := c.broker.GetMessage(ctx)
			if err != nil {
				c.config.Logger.Info("broker stopped", "reason", err)
				return
			}

			c.config.Logger.Debug("dispatching task", "queue", t.Queue)

			jobWg.Add(1)
			job := worker.NewJob(t, &jobWg)
			select {
			case JobQueue <- job:
			case <-ctx.Done():
				jobWg.Done()
				return
			}
		}
	}()

	return nil
}

// Stop gracefully shuts down the broker, dispatcher/workers and the task
// processing loop, and waits for them to finish. It never waits past ctx's
// deadline/cancellation, so passing a context.WithTimeout guarantees Stop
// returns promptly even if something is stuck.
//
// Shutdown order matters for correctness: the AMQP connection must stay open
// until all in-flight tasks have acked/nacked their deliveries, so we close
// the broker only after the task loop (and its jobWg) have fully drained.
func (c *Celerity) Stop(ctx context.Context) {
	c.config.Logger.Info("stopping")

	c.dispatcher.Stop()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		c.config.Logger.Info("stopped")
	case <-ctx.Done():
		c.config.Logger.Warn("timed out stopping, forcing shutdown")
	}

	// Close the broker after all tasks have acked so the AMQP connection is
	// still alive when worker.go calls task.Delivery.Ack().
	c.broker.Close(ctx)
	// Close the backend after the broker: SetResult is called before Ack in
	// worker.go, so by the time broker.Close() returns the backend is idle.
	c.backend.Close(ctx)
}

func (c *Celerity) RegisterTask(name string, fn any, paramNames []string) error {
	return c.registry.Register(name, fn, paramNames)
}

// newBrokerForURL selects a Broker implementation based on the URL scheme.
// This is the extension point for future brokers (redis://, mongodb://, etc.).
func newBrokerForURL(
	ctx context.Context,
	logger *slog.Logger,
	config broker.BrokerConfig,
) (broker.Broker, error) {
	u, err := neturl.Parse(config.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid broker URL: %w", redact.Err(err))
	}
	switch u.Scheme {
	case "amqp", "amqps":
		return broker.NewRabbitMQBroker(ctx, logger, config), nil
	default:
		return nil, fmt.Errorf("unsupported broker scheme %q", u.Scheme)
	}
}

// newBackendForURL selects a Backend implementation based on the URL scheme.
// This is the extension point for future result backends (redis://, mongodb://, etc.).
func newBackendForURL(
	ctx context.Context,
	logger *slog.Logger,
	config broker.BackendConfig,
) (backend.Backend, error) {
	u, err := neturl.Parse(config.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid backend URL: %w", redact.Err(err))
	}
	switch u.Scheme {
	case "amqp", "amqps":
		b := backend.NewRabbitMQBackend(ctx, config.URL, logger)
		if err := b.Connect(); err != nil {
			return nil, fmt.Errorf("connect to backend: %w", err)
		}
		return b, nil
	case "redis", "rediss":
		b := backend.NewRedisBackend(ctx, config.URL, logger)
		if err := b.Connect(); err != nil {
			return nil, fmt.Errorf("connect to backend: %w", err)
		}
		return b, nil
	default:
		return nil, fmt.Errorf("unsupported backend scheme %q", u.Scheme)
	}
}
