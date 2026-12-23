# Celerity

A Go implementation of a [Celery](https://docs.celeryq.dev/)-compatible task queue worker. Celerity consumes Celery v2 messages from RabbitMQ and dispatches them to registered Go handler functions, letting Python Celery producers talk to Go consumers.

## Features

- Consumes tasks published by Python Celery (v2 message format)
- Publishes tasks to Celery queues from Go
- Retrieves task results from Go using generics (`GetResult[T]`)
- Positional and keyword argument support with automatic type coercion from JSON
- Configurable worker pool and AMQP prefetch count
- Optional late acknowledgement (`AcksLate`)
- Automatic retries with configurable per-task retry limit
- Graceful shutdown with bounded timeouts
- Structured logging via `log/slog` with task-scoped context
- Task context in handlers (`CurrentTask`: ID, retries, lineage, headers) and custom headers, propagated from task to task like a Python request context

## Requirements

- Go 1.22+
- RabbitMQ (via Docker or standalone)

## Quick start

**1. Start RabbitMQ:**

```bash
docker-compose up -d
```

**2. Register tasks and start the worker:**

```go
package main

import (
    "context"
    "log"
    "os/signal"
    "syscall"
    "time"

    "github.com/kgantsov/celerity"
)

func main() {
    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
    defer stop()

    c := celerity.NewCelerity(
        "amqp://guest:guest@localhost:5672/",
        []string{"celery"},
        celerity.WithWorkers(5),
        celerity.WithPrefetchCount(5),
        celerity.WithAcksLate(true),
    )

    c.RegisterTask("hello.add", AddTask, []string{"a", "b"})

    if err := c.Start(ctx); err != nil {
        log.Fatalf("failed to start: %v", err)
    }
    <-ctx.Done()
    stop()

    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    c.Stop(shutdownCtx)
}

func AddTask(a, b int) (int, error) {
    return a + b, nil
}
```

**3. Submit tasks from Python:**

```python
from celery import Celery

app = Celery('hello', broker='amqp://guest:guest@localhost:5672//')

@app.task
def add(a, b):
    return a + b

add.delay(5, 3)
```

See [`_examples/worker/`](./_examples/worker/) for a full working example.

## Publishing tasks from Go

Use `Client` to enqueue tasks without running a worker:

```go
client := celerity.NewClient("amqp://guest:guest@localhost:5672/")
if err := client.Connect(); err != nil {
    log.Fatal(err)
}

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
defer client.Close(ctx)

task, err := client.Publish(ctx, "hello.add", celerity.PublishOptions{
    Args:  []any{5, 3},
    Queue: "celery", // defaults to "celery" if omitted
})
```

`PublishOptions` fields:

| Field | Default | Description |
|---|---|---|
| `Queue` | `"celery"` | Destination queue |
| `Args` | `nil` | Positional arguments |
| `Kwargs` | `nil` | Keyword arguments |
| `TaskID` | auto UUID | Celery task ID |

See [`_examples/client/`](./_examples/client/) for a runnable example.

Messages are standard Celery protocol v2, so Python Celery workers consume them like
tasks sent from Python: the core v2 header set (`lang`, `root_id`, `origin`,
`argsrepr`, ...), `content_encoding: utf-8`, and persistent delivery
(`delivery_mode=2`). [`_examples/python_worker/`](./_examples/python_worker/) is a
Python worker to check this against.

The client publishes on one reused AMQP channel, one publish at a time. After a
dropped connection it reconnects in the background. `Publish` returns by its
context's deadline even if the network stalls, and fails fast where it can, so
callers can retry or report the failure. A context timeout means the task may or
may not have been published (a write already under way cannot be cancelled); a
publish still waiting for its turn is never sent. Failed publishes are not
retried. Errors to check with `errors.Is` / `errors.As`:

| Error | Meaning |
|---|---|
| `ErrNotConnected` | Not connected yet, reconnecting, or the connection dropped during the publish: a later `Publish` may succeed. |
| `ErrBlocked` | RabbitMQ is refusing publishes because of a memory or disk alarm: a later `Publish` may succeed. |
| `ErrClosed` | `Close` was called: final. |
| `ErrNotConfirmed` | With publisher confirms, RabbitMQ did not confirm the task (it may or may not have been delivered). |
| `ErrMessageTooLarge` | The task's message is larger than `WithClientMaxMessageSize` allows; it was not sent. |
| `*QueueDeclareError` | RabbitMQ refused to declare the destination queue. For `PRECONDITION_FAILED` (the queue exists with other arguments) and `ACCESS_REFUSED`, the message says how to fix it. |

Publisher confirms are off by default, as in Celery. Turn them on with
`WithClientPublisherConfirms(true)` so that `Publish` returns only once RabbitMQ
has taken the task; workers have `WithPublisherConfirms` for the tasks they
republish to retry them. Publishes share one channel, so a refused declare of one
queue, which closes the channel, also fails the confirms still pending on it with
`ErrNotConfirmed`.

RabbitMQ rejects a message larger than its `max_message_size` by closing the
channel. Without confirms that drops the message silently, along with other
publishes sent on the shared channel before the client notices. So `Publish`
refuses a message over `WithClientMaxMessageSize` with `ErrMessageTooLarge`
without sending it. The default, 16 MiB, is RabbitMQ 4's default; match your
server's setting (RabbitMQ 3.x defaults to 128 MiB). Other rejections, such as a
user without write permission, act the same way: turn on confirms to catch them.

Like Celery's producer, the client declares the destination queue (durable, not
auto-delete) before the first publish to it, once per channel.

### Queue types

Declared queues are classic by default. Choose the type with `WithClientQueueType`,
and override it for single queues with `WithClientQueueTypeFor`, e.g. while moving
queues to quorum one at a time:

```go
client := celerity.NewClient(
    "amqp://guest:guest@localhost:5672/",
    celerity.WithClientQueueType(celerity.QueueTypeQuorum),
    celerity.WithClientQueueTypeFor("legacy", celerity.QueueTypeClassic),
)
```

| Type | Declared with | Notes |
|---|---|---|
| `QueueTypeClassic` (default) | no `x-queue-type` argument | Same as Celery's default; matches a queue declared without arguments. |
| `QueueTypeQuorum` | `x-queue-type: quorum` | Python workers need `task_default_queue_type = "quorum"` (Celery 5.5+) for the default queue, `task_create_missing_queue_type = "quorum"` (Celery 5.6+) for queues created on demand, or a matching `task_queues` entry, to declare the queue the same way. |
| `QueueTypeStream` | `x-queue-type: stream` | Python Celery workers cannot consume streams. |

The type must match the queue if it already exists: RabbitMQ refuses a declare of
another type (or with other arguments, such as `x-max-priority`) with
`PRECONDITION_FAILED`, and `Publish` returns a `*QueueDeclareError` that says how
to fix it. Set the matching type, or turn declaring off with
`WithClientDeclareQueues(false)`. Declaring also needs the RabbitMQ user's
`configure` permission on the queue (`ACCESS_REFUSED` otherwise).
`Connect` rejects an unknown type.

## Retrieving task results

Pass `WithClientBackendURL` when creating the client, then call `GetResult[T]` on the returned `*Task`:

```go
client := celerity.NewClient(
    "amqp://guest:guest@localhost:5672/",
    celerity.WithClientBackendURL("amqp://guest:guest@localhost:5672/"),
)
if err := client.Connect(); err != nil {
    log.Fatal(err)
}

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
defer client.Close(ctx)

task, err := client.Publish(ctx, "hello.add", celerity.PublishOptions{
    Args: []any{5, 3},
})
if err != nil {
    log.Fatal(err)
}

result, err := celerity.GetResult[int](ctx, task)
// result == 8
```

`GetResult[T]` blocks until the worker publishes the result, the context deadline is exceeded, or the connection drops. The type parameter `T` must match what the registered handler returns.

For the worker to send results back, configure it with `WithBackendURL`:

```go
c := celerity.NewCelerity(
    "amqp://guest:guest@localhost:5672/",
    []string{"celery"},
    celerity.WithBackendURL("amqp://guest:guest@localhost:5672/"),
)
```

Without `WithBackendURL`, task results are silently discarded by the worker.

## Configuration

### Worker options (`NewCelerity`)

| Option | Default | Description |
|---|---|---|
| `WithWorkers(n)` | `5` | Number of concurrent worker goroutines |
| `WithPrefetchCount(n)` | `5` | AMQP QoS prefetch count |
| `WithAcksLate(bool)` | `false` | Acknowledge messages after the handler returns instead of on delivery |
| `WithLogger(logger)` | `slog.Default()` | Structured logger used by all internal components |
| `WithBackendURL(url)` | `""` (disabled) | Result backend URL. When set, the worker publishes task results so clients can retrieve them. Supports `amqp://` / `amqps://`. |
| `WithPublisherConfirms(bool)` | `false` | Wait for RabbitMQ's publisher confirm when republishing a task to retry it; an unconfirmed republish counts as failed (see [Retries](#retries)). |

### Client options (`NewClient`)

| Option | Default | Description |
|---|---|---|
| `WithClientLogger(logger)` | `slog.Default()` | Structured logger |
| `WithClientBackendURL(url)` | `""` (disabled) | Result backend URL. Required to use `GetResult`. Supports `amqp://` / `amqps://`. |
| `WithClientDeclareQueues(bool)` | `true` | Declare the destination queue (durable) before the first publish to it, as Celery does. |
| `WithClientQueueType(t)` | `QueueTypeClassic` | Type of the queues the client declares: `QueueTypeClassic`, `QueueTypeQuorum` or `QueueTypeStream`. |
| `WithClientQueueTypeFor(queue, t)` | — | Type for one queue, overriding `WithClientQueueType`. |
| `WithClientPublisherConfirms(bool)` | `false` | `Publish` waits for RabbitMQ's publisher confirm and returns `ErrNotConfirmed` without one. |
| `WithClientMaxMessageSize(bytes)` | `16 << 20` (16 MiB) | `Publish` refuses a larger message body with `ErrMessageTooLarge` instead of sending it. Match RabbitMQ's `max_message_size`; `0` turns the check off. |
| `WithClientPropagateHeaders(names...)` | none | `Publish` called with a task handler's `ctx` copies these headers (e.g. `__metadata__`) from the running task into the task it publishes. See [Task context and headers](#task-context-and-headers). |

## Registering tasks

```go
c.RegisterTask("task.name", HandlerFunc, []string{"param1", "param2"})
```

- The parameter names must match the kwargs keys sent by the Python producer.
- Arguments are matched positionally first, then by name from kwargs.
- JSON numeric types (`float64`) are automatically coerced to the Go parameter type (`int`, `float32`, etc.).
- Complex types (`map[string]any`, structs, slices) are handled via JSON round-trip.

## Logging

Celerity uses `log/slog` internally. Pass any `*slog.Logger` via `WithLogger`; all internal components (broker, dispatcher, workers) inherit it with their own `component` attribute pre-set.

```go
logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
c := celerity.NewCelerity(url, queues, celerity.WithLogger(logger))
```

### Logging inside task handlers

If a handler accepts `context.Context` as its first parameter, Celerity injects a logger pre-tagged with the task name and ID. Retrieve it with `celerity.Logger(ctx)`:

```go
func ReindexFileTask(ctx context.Context, fileID string) error {
    log := celerity.Logger(ctx)
    log.Info("reindexing file", "file_id", fileID)
    // every line automatically carries task= and id=
    return nil
}

// paramNames does not include ctx
c.RegisterTask("hello.reindex_file", ReindexFileTask, []string{"file_id"})
```

Handlers that don't need logging can omit `ctx` entirely — the signature is unchanged and the feature is strictly opt-in.

## Task context and headers

A handler that takes `context.Context` first can read the task it runs with `celerity.CurrentTask(ctx)`: its ID, name, queue, retry count, lineage (`RootID`, `ParentID`) and every header of the message it arrived in, custom ones such as `__metadata__` included. Header values are as the AMQP library decoded them: a Python `dict` arrives as `amqp.Table` (a `map[string]any`), a `list` as `[]any`, an `int` as one of `int8` to `int64`.

```go
func ReindexFileTask(ctx context.Context, fileID string) error {
    task, _ := celerity.CurrentTask(ctx)
    meta, _ := task.Headers["__metadata__"].(amqp.Table)
    celerity.Logger(ctx).Info("reindexing", "attempt", task.Retries+1, "request_id", meta["request_id"])
    return nil
}
```

`PublishOptions.Headers` sets custom headers on a published task; Python handlers read them from `self.request`. Celery's own header names (`id`, `retries`, `root_id`, …) are refused.

Pass the handler's `ctx` to `Client.Publish` to publish a child task. As in Celery, its `parent_id` is the running task and its `root_id` the running task's root. Python services usually carry a request context from task to task with Celery signals; `WithClientPropagateHeaders` does the same, copying the named headers from the running task, unchanged, into every task published with its `ctx`:

```go
client := celerity.NewClient(brokerURL, celerity.WithClientPropagateHeaders("__metadata__"))

func ProcessJobTask(ctx context.Context, jobID string) error {
    // The child carries this task's __metadata__, root_id and, as parent_id, its ID.
    _, err := client.Publish(ctx, "jobs.update_parent", celerity.PublishOptions{Args: []any{jobID}})
    return err
}
```

## Retries

To retry a failed task, return a `*celerity.RetryError` from the handler:

```go
func UpdateMetadataTask(assetID string) error {
    if err := elastic.Update(assetID); err != nil {
        return &celerity.RetryError{Err: err, MaxRetries: 3}
    }
    return nil
}
```

The task is republished to the same queue and retried up to `MaxRetries` times. The retry keeps the headers the task arrived with (`root_id`, `parent_id`, `group`, `timelimit`, `expires`, custom headers), as Celery's `Task.retry` does, so its lineage and group survive. Returning a plain `error` (not wrapped in `RetryError`) will not trigger a retry. Use `WithAcksLate(true)` so that a task whose worker dies mid-retry is redelivered rather than lost.

If the republish fails (RabbitMQ is unreachable or blocked, an attempt takes longer than 30 seconds, or, with `WithPublisherConfirms(true)`, RabbitMQ does not confirm it), the task is not lost: the worker tries the republish again, waiting 1 second at first and doubling up to 30 seconds, until it succeeds. The task does not run again meanwhile, and that worker slot stays busy. An attempt that timed out may still have gone out, so the task can run twice. If the worker stops before the republish succeeds, the task is requeued with acks late; without acks late it was acked before it ran, so it ends with a `FAILURE` result.

## Project layout

```
celerity.go              # Worker API: NewCelerity, Start, Stop, RegisterTask, Logger, CurrentTask
client.go                # Publisher API: NewClient, Connect, Publish, GetResult, Close
internal/
  backend/               # Result backend interface + RabbitMQ implementation
  broker/                # RabbitMQ AMQP consumer + publisher; Publisher/Broker interfaces
  ctxlog/                # Context key for task-scoped logger propagation
  protocol/celery/       # Celery v2 message parser/serialiser
  redact/                # Masks passwords in URLs before they are logged
  registry/              # Task name → handler function mapping (reflection-based)
  worker/                # Dispatcher + worker pool
  task/                  # Task struct
  taskctx/               # Context key for the running task's details (CurrentTask)
_examples/worker/        # Runnable worker example
_examples/client/        # Runnable publisher + result retrieval example
_examples/python_worker/ # Python Celery worker for checking Go → Python interop
```

## Development

```bash
# Run tests
go test ./...

# Run integration tests (needs the RabbitMQ and Redis from docker-compose; the
# broker tests use the management API and each connect as their own throwaway
# user). Override the endpoints with CELERITY_AMQP_URL (default
# amqp://guest:guest@localhost:5672/) and CELERITY_MGMT_URL (default
# http://guest:guest@localhost:15672).
go test -tags integration ./...

# Run a single test
go test -run TestName ./internal/...

# Vet
go vet ./...

# Tidy modules
go mod tidy

# Start infrastructure
docker-compose up -d
```

## Architecture

```
RabbitMQ → Broker → Protocol parser → Registry.Execute → handler function
                                                        ↓
                                             Backend.SetResult → result queue
                                                        ↑
                                             Client.GetResult[T]
```

The broker spawns one consumer goroutine per queue (Qos=1 by default). The dispatcher fans tasks out to a fixed pool of worker goroutines via a shared job channel. The result backend maintains its own AMQP connection and reconnects automatically on drops. Shutdown is driven by context cancellation and propagates through each layer. The context passed to `Stop()` (worker) or `Close()` (client) bounds the entire shutdown sequence — both the task drain and the AMQP connection teardown — giving callers a single timeout to reason about.

## License

MIT
