package worker

import (
	"context"
	"errors"
	"log/slog"

	"time"

	"github.com/kgantsov/celerity/internal/backend"
	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/ctxlog"
	"github.com/kgantsov/celerity/internal/protocol/celery"
	"github.com/kgantsov/celerity/internal/registry"
	"github.com/kgantsov/celerity/internal/task"
	"github.com/kgantsov/celerity/internal/taskctx"
)

type WorkerConfig struct {
	Count    int
	AcksLate bool
}

// Worker represents the worker that executes the job
type Worker struct {
	logger     *slog.Logger
	config     WorkerConfig
	broker     broker.Broker
	backend    backend.Backend
	registry   *registry.TaskRegistry
	WorkerPool chan chan Job
	JobChannel chan Job
	ctx        context.Context
	cancel     context.CancelFunc
	proto      celery.Protocol
}

func NewWorker(
	logger *slog.Logger,
	registry *registry.TaskRegistry,
	workerPool chan chan Job,
	config WorkerConfig,
	broker broker.Broker,
	backend backend.Backend,
	proto celery.Protocol,
) *Worker {
	return &Worker{
		logger:     logger,
		config:     config,
		broker:     broker,
		backend:    backend,
		registry:   registry,
		WorkerPool: workerPool,
		JobChannel: make(chan Job),
		proto:      proto,
	}
}

// Start method starts the run loop for the worker. It derives its own
// cancelable context from ctx, so the worker stops as soon as either ctx is
// canceled or Stop() is called, whichever happens first.
func (w *Worker) Start(ctx context.Context) {
	w.ctx, w.cancel = context.WithCancel(ctx)

	w.logger.Debug("worker started")

	go func() {
		for {
			// register the current worker into the worker queue.
			select {
			case w.WorkerPool <- w.JobChannel:
			case <-w.ctx.Done():
				return
			}

			select {
			case job := <-w.JobChannel:
				msg := job.GetMessage()

				tk, err := w.proto.ToTask(msg)
				if err != nil {
					// It cannot succeed on redelivery either. Left unacked, it
					// would hold a prefetch slot until the channel closed, and
					// enough of them would stop the queue's consumer.
					w.logger.Error("failed to parse message, rejecting it", "err", err)
					if msg.Delivery != nil {
						if err := msg.Delivery.Reject(); err != nil {
							w.logger.Error("failed to reject message", "err", err)
						}
					}
					job.GetWaitGroup().Done()
					continue
				}

				logger := w.logger.With("task", tk.Task, "id", tk.ID)
				logger.Debug("processing task")

				if !w.config.AcksLate {
					tk.Delivery.Ack(false)
				}

				execCtx := taskctx.With(ctxlog.With(w.ctx, logger), taskInfo(tk))
				result, err := w.registry.Execute(execCtx, tk.Task, tk.Args, tk.Kwargs)

				// cleanupCtx is intentionally detached from w.ctx: cleanup
				// (SetResult, Ack) must complete even when the worker context
				// is cancelled during graceful shutdown.
				cleanupCtx := ctxlog.With(context.Background(), logger)

				if err != nil {
					logger.Error("task execution failed", "err", err)
					w.handleFailure(cleanupCtx, logger, tk, err, result)
				} else {
					logger.Debug("task succeeded", "result", result)

					w.replyToResultQueue(cleanupCtx, logger, tk, "SUCCESS", result)
					w.ack(tk)
				}

				job.GetWaitGroup().Done()

			case <-w.ctx.Done():
				// context was canceled (e.g. Ctrl+C, or Stop() was called);
				// stop picking up work
				return
			}
		}
	}()
}

// taskInfo describes tk for its handler's context.
func taskInfo(tk *task.Task) taskctx.Info {
	rootID, _ := tk.Headers["root_id"].(string)
	parentID, _ := tk.Headers["parent_id"].(string)
	return taskctx.Info{
		ID:       tk.ID,
		Name:     tk.Task,
		Queue:    tk.QueueName,
		Retries:  int(tk.RetryCount),
		RootID:   rootID,
		ParentID: parentID,
		Headers:  tk.Headers,
	}
}

// handleFailure settles a task whose execution failed: it retries the task
// when its error asks for that and retries remain, writes a FAILURE result
// once they run out, and acks the delivery with AcksLate.
func (w *Worker) handleFailure(
	ctx context.Context, logger *slog.Logger, tk *task.Task, err error, result any,
) {
	retryable, ok := errors.AsType[task.Retryable](err)
	if ok && tk.RetryCount < retryable.GetMaxRetries() {
		w.retry(ctx, logger, tk, result)
		return
	}
	if ok {
		logger.Warn("max retries reached")
		w.replyToResultQueue(ctx, logger, tk, "FAILURE", result)
	}
	w.ack(tk)
}

// republishTimeout bounds one republish attempt, including the wait for
// RabbitMQ's confirm when publisher confirms are on.
const republishTimeout = 30 * time.Second

// The wait between republish attempts starts at republishBackoff and doubles
// up to republishMaxBackoff. Variables so that tests can shorten them.
var (
	republishBackoff    = time.Second
	republishMaxBackoff = 30 * time.Second
)

// retry republishes tk for its next attempt, then acks the delivery with
// AcksLate. A failed republish must not lose the task, so it is tried again,
// with backoff, until it succeeds or the worker stops, keeping the delivery
// unacked meanwhile. Requeueing the delivery instead would run the task again
// at once, in a tight loop for as long as RabbitMQ stays blocked or
// unreachable, and a quorum queue drops a message after its delivery limit
// (20 by default since RabbitMQ 4.0). If the worker stops first, the delivery
// is requeued with AcksLate; without AcksLate it was acked before execution,
// so a FAILURE result is written. A republish that timed out may still have
// gone out, so the task may run twice.
func (w *Worker) retry(ctx context.Context, logger *slog.Logger, tk *task.Task, result any) {
	logger.Info("retrying task", "attempt", tk.RetryCount+1)
	tk.RetryCount++

	msg, err := w.proto.ToRawMessage(tk)
	if err != nil {
		logger.Error("failed to serialize task for retry", "err", err)
		w.replyToResultQueue(ctx, logger, tk, "FAILURE", result)
		w.ack(tk)
		return
	}

	if w.republish(ctx, logger, msg) {
		w.ack(tk)
		return
	}
	if w.config.AcksLate {
		logger.Warn("worker stopping before the retry was republished, requeueing the task")
		if err := tk.Delivery.Nack(false); err != nil {
			logger.Error("failed to requeue task", "err", err)
		}
		return
	}
	logger.Error("worker stopping before the retry was republished")
	w.replyToResultQueue(ctx, logger, tk, "FAILURE", result)
}

// republish publishes msg, trying again with backoff until it succeeds or
// the worker stops. It reports whether it succeeded.
func (w *Worker) republish(ctx context.Context, logger *slog.Logger, msg *broker.RawMessage) bool {
	backoff := republishBackoff
	for {
		pubCtx, cancel := context.WithTimeout(ctx, republishTimeout)
		err := w.broker.PublishMessage(pubCtx, msg)
		cancel()
		if err == nil {
			return true
		}
		logger.Error("failed to republish task for retry, trying again", "err", err, "in", backoff)
		select {
		case <-w.ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, republishMaxBackoff)
	}
}

// ack acks tk's delivery when acks are late; otherwise it was acked before
// execution.
func (w *Worker) ack(tk *task.Task) {
	if w.config.AcksLate {
		tk.Delivery.Ack(false)
	}
}

func (w *Worker) replyToResultQueue(
	ctx context.Context, logger *slog.Logger, tk *task.Task, status string, result any,
) {
	taskID := w.backend.ResultKey(tk)
	if taskID == "" {
		logger.Debug("no task id, skipping result publish")
		return
	}
	msg, err := w.proto.BuildReplyMessage(tk, status, result)
	if err != nil {
		logger.Error("failed to build reply message", "err", err)
		return
	}
	if err := w.backend.SetResult(ctx, taskID, msg.Body, 24*time.Hour); err != nil {
		logger.Error("failed to set result", "err", err)
	}
}

// Stop signals the worker to stop listening for work requests. It is safe
// to call multiple times, and safe to call even if Start was never called.
func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}
}
