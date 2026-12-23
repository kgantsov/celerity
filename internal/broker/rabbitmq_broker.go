package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/kgantsov/celerity/internal/redact"
)

// reconnectDelay is how long manageConnection waits between dial attempts.
const reconnectDelay = 5 * time.Second

// RabbitMQBroker manages the connection and workers for RabbitMQ.
type RabbitMQBroker struct {
	config  BrokerConfig
	msgChan chan *RawMessage
	// parentCtx signals that the caller wants to stop consuming new messages
	// (e.g. Ctrl+C). Consumer goroutines exit when it fires, but the AMQP
	// connection is kept alive so in-flight tasks can still ack/nack their
	// deliveries. Only Close() — which cancels ctx — actually tears down the
	// connection.
	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc
	logger    *slog.Logger
	wg        sync.WaitGroup
	closeOnce sync.Once
	connMu    sync.RWMutex
	conn      *amqp.Connection

	// pubLock is a one-slot lock that serialises publishes and guards the
	// publish channel fields below. A channel rather than a mutex, so that a
	// publish waiting for its turn gives up when its ctx ends or the broker
	// closes. Close never takes it, so a stuck publish cannot stall Close.
	pubLock        chan struct{}
	pubCh          *amqp.Channel
	pubConn        *amqp.Connection    // the connection pubCh was opened on
	declared       map[string]struct{} // queues declared on pubCh, like kombu's maybe_declare cache
	channelsOpened int                 // publish channels opened; tests check reuse with it

	// consumerChannelsOpened counts consumer channels opened; tests check
	// with it that a cancelled consumer subscribes again on its channel.
	consumerChannelsOpened atomic.Int64

	// blockedConn is the connection RabbitMQ is blocking during a memory or
	// disk alarm, nil when none is, so that publishes fail fast with
	// ErrBlocked instead of hanging on a socket RabbitMQ has stopped reading.
	// Holding the connection, not a flag, means a block ends with its
	// connection and one connection's watcher cannot clear another's block.
	blockedConn atomic.Pointer[amqp.Connection]
}

// NewRabbitMQBroker initializes a new broker instance. parentCtx signals when
// to stop consuming (e.g. on Ctrl+C); call Close() separately to actually tear
// down the AMQP connection once all in-flight tasks have finished.
func NewRabbitMQBroker(
	parentCtx context.Context,
	logger *slog.Logger,
	config BrokerConfig,
) *RabbitMQBroker {
	// Derive ctx from Background, not from parentCtx. This keeps the AMQP
	// connection alive even after parentCtx is canceled, so workers can still
	// ack deliveries for tasks they picked up before the shutdown signal.
	ctx, cancel := context.WithCancel(context.Background())
	return &RabbitMQBroker{
		config:    config,
		msgChan:   make(chan *RawMessage),
		parentCtx: parentCtx,
		ctx:       ctx,
		cancel:    cancel,
		logger:    logger,
		pubLock:   make(chan struct{}, 1),
	}
}

// Connect dials RabbitMQ synchronously, so an unreachable broker or a bad URL
// is reported to the caller, and then keeps the connection alive in the
// background, reconnecting after a drop. It starts no consumers. Use it when
// only publishing is needed (e.g. Client); use Start() to consume. Call only
// one of Connect and Start.
func (b *RabbitMQBroker) Connect() error {
	conn, err := amqp.Dial(b.config.URL)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", redact.Err(err))
	}
	b.logger.Info("connected to RabbitMQ", "url", redact.URL(b.config.URL))
	// Adopt it before returning, so Publish works as soon as Connect returns
	// rather than only once manageConnection has started.
	b.adopt(conn)

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		b.manageConnection(conn)
	}()
	return nil
}

// Start launches the background connection manager and workers.
func (b *RabbitMQBroker) Start() {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		b.manageConnection(nil)
	}()
}

// GetMessage blocks until a task is available on ANY of the configured queues,
// or until the broker is closed.
func (b *RabbitMQBroker) GetMessage(ctx context.Context) (*RawMessage, error) {
	select {
	case task, ok := <-b.msgChan:
		if !ok {
			return nil, fmt.Errorf("broker is closed")
		}
		return task, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.parentCtx.Done():
		return nil, fmt.Errorf("broker stopped consuming")
	case <-b.ctx.Done():
		return nil, fmt.Errorf("broker is closed")
	}
}

// PublishMessage publishes msg as a persistent message to the default
// exchange with routing key msg.Queue, declaring the queue first when
// DeclareQueues is set (once per channel). Publishes share one channel and go
// out one at a time.
//
// It returns by ctx's deadline even when the network is stuck, and fails fast
// where it can: ErrNotConnected while reconnecting, ErrBlocked while RabbitMQ
// blocks the connection (memory or disk alarm), ErrClosed after Close,
// ErrMessageTooLarge for a body over MaxMessageSize, and a *QueueDeclareError
// when the declare fails. With PublisherConfirms it waits
// for RabbitMQ's confirm and returns ErrNotConfirmed when RabbitMQ nacks the
// message or the channel closes first. Failed publishes are not retried: the
// caller decides.
//
// A ctx error means the message may or may not have been published: a write
// already under way cannot be cancelled and may still complete. A publish
// still waiting for its turn when ctx ends is never sent.
func (b *RabbitMQBroker) PublishMessage(ctx context.Context, msg *RawMessage) error {
	// Fail fast, without queuing behind other publishes.
	if b.ctx.Err() != nil {
		return ErrClosed
	}
	if b.isBlocked() {
		return ErrBlocked
	}
	if limit := b.config.MaxMessageSize; limit > 0 && len(msg.Body) > limit {
		return fmt.Errorf("publish to %q: %w: %d bytes, limit %d",
			msg.Queue, ErrMessageTooLarge, len(msg.Body), limit)
	}

	// amqp091 cannot cancel a write or an RPC once it has started, so the
	// network work runs in its own goroutine and this caller waits only as
	// long as ctx allows, even when a publish ahead of it is stuck. The
	// goroutine ends when send returns: at once if ctx ends or the broker
	// closes while it waits for its turn, otherwise once its own network call
	// fails or completes.
	type result struct {
		confirm *amqp.DeferredConfirmation
		err     error
	}
	done := make(chan result, 1) // buffered, so the goroutine never blocks on it
	go func() {
		confirm, err := b.send(ctx, msg)
		done <- result{confirm, err}
	}()

	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		select {
		case r = <-done: // it finished as ctx ended: report what happened
		default:
			return ctx.Err()
		}
	}
	if r.err != nil || r.confirm == nil {
		return r.err
	}
	// Wait outside pubLock, so other publishes proceed meanwhile.
	acked, err := r.confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for confirm of publish to %q: %w", msg.Queue, err)
	}
	if !acked {
		return fmt.Errorf("publish to %q: %w", msg.Queue, ErrNotConfirmed)
	}
	return nil
}

// send publishes msg on the shared publish channel. With PublisherConfirms it
// returns the confirmation to wait for.
func (b *RabbitMQBroker) send(ctx context.Context, msg *RawMessage) (*amqp.DeferredConfirmation, error) {
	select {
	case b.pubLock <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.ctx.Done():
		return nil, ErrClosed
	}
	defer func() { <-b.pubLock }()

	// The caller may have given up while this publish waited for its turn
	// (select picks at random when several cases are ready): then it must
	// not be sent, or a retry by the caller would duplicate it.
	// PublishWithContext refuses a done ctx too, but only after the declare.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.ctx.Err() != nil {
		return nil, ErrClosed
	}
	if b.isBlocked() {
		return nil, ErrBlocked
	}
	b.connMu.RLock()
	conn := b.conn
	b.connMu.RUnlock()
	if conn == nil || conn.IsClosed() {
		return nil, ErrNotConnected
	}

	// Reuse the channel unless it has closed or belongs to a connection a
	// reconnect replaced. A failed publish needs no cleanup: a refused
	// declare closes the channel and a failed write closes the connection,
	// so the next publish opens a new channel here.
	if b.pubCh == nil || b.pubCh.IsClosed() || b.pubConn != conn {
		if err := b.openPublishChannel(conn); err != nil {
			return nil, b.connErr("open publish channel", err)
		}
	}

	if _, done := b.declared[msg.Queue]; b.config.DeclareQueues && msg.Queue != "" && !done {
		_, err := b.pubCh.QueueDeclare(
			msg.Queue,
			true,  // durable
			false, // autoDelete
			false, // exclusive
			false, // noWait
			b.config.queueArgs(msg.Queue),
		)
		if err != nil {
			if !IsRefusal(err) {
				// The connection failed under the declare: not a problem
				// with the queue.
				return nil, b.connErr(fmt.Sprintf("declare queue %q", msg.Queue), err)
			}
			return nil, &QueueDeclareError{Queue: msg.Queue, Err: err}
		}
		b.declared[msg.Queue] = struct{}{}
	}

	contentType := msg.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	publishing := amqp.Publishing{
		ContentType:     contentType,
		ContentEncoding: msg.ContentEncoding,
		DeliveryMode:    amqp.Persistent, // Celery's default delivery_mode=2
		Headers:         msg.Headers,
		Body:            msg.Body,
		ReplyTo:         msg.ReplyTo,
		CorrelationId:   msg.CorrelationID,
	}
	// Default exchange, routing key == queue name.
	var confirm *amqp.DeferredConfirmation
	var err error
	if b.config.PublisherConfirms {
		confirm, err = b.pubCh.PublishWithDeferredConfirmWithContext(ctx, "", msg.Queue, false, false, publishing)
	} else {
		err = b.pubCh.PublishWithContext(ctx, "", msg.Queue, false, false, publishing)
	}
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, err
		}
		// basic.publish gets no reply, so a failure is the channel or the
		// connection closing under it.
		return nil, b.connErr(fmt.Sprintf("publish to %q", msg.Queue), err)
	}
	return confirm, nil
}

// connErr reports a network call that failed because the connection or
// channel closed under it: as ErrClosed after Close, as ErrNotConnected
// otherwise, keeping the library's error in the chain.
func (b *RabbitMQBroker) connErr(op string, err error) error {
	if b.ctx.Err() != nil {
		return fmt.Errorf("%s: %w", op, ErrClosed)
	}
	return fmt.Errorf("%s: %w: %w", op, ErrNotConnected, err)
}

// openPublishChannel opens the shared publish channel on conn, in confirm
// mode when PublisherConfirms is set, with an empty declare cache.
func (b *RabbitMQBroker) openPublishChannel(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if b.config.PublisherConfirms {
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			return fmt.Errorf("enable publisher confirms: %w", err)
		}
	}
	b.pubCh, b.pubConn = ch, conn
	b.declared = make(map[string]struct{})
	b.channelsOpened++
	return nil
}

// adopt makes conn the current connection, after registering for its
// connection.blocked notifications: registering first means no publish on
// conn can draw a notification nobody receives.
func (b *RabbitMQBroker) adopt(conn *amqp.Connection) {
	// The library closes blockings when the connection closes, which ends
	// watchBlocked.
	blockings := conn.NotifyBlocked(make(chan amqp.Blocking, 1))
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		b.watchBlocked(conn, blockings)
	}()
	b.connMu.Lock()
	b.conn = conn
	b.connMu.Unlock()
}

// isBlocked reports whether RabbitMQ is blocking the current connection.
func (b *RabbitMQBroker) isBlocked() bool {
	conn := b.blockedConn.Load()
	return conn != nil && !conn.IsClosed()
}

// watchBlocked tracks RabbitMQ's connection.blocked/unblocked notifications
// for conn until it closes, which closes blockings.
func (b *RabbitMQBroker) watchBlocked(conn *amqp.Connection, blockings <-chan amqp.Blocking) {
	for blocking := range blockings {
		if blocking.Active {
			b.logger.Warn("RabbitMQ blocked the connection; publishes fail with ErrBlocked", "reason", blocking.Reason)
			b.blockedConn.Store(conn)
		} else {
			b.logger.Info("RabbitMQ unblocked the connection")
			b.blockedConn.CompareAndSwap(conn, nil)
		}
	}
	b.blockedConn.CompareAndSwap(conn, nil)
}

// Close gracefully shuts down the broker, stopping all workers and active connections.
// ctx bounds how long Close will wait; cancel it (e.g. via context.WithTimeout)
// to cap the wait and force a shutdown if something is stuck.
func (b *RabbitMQBroker) Close(ctx context.Context) {
	b.closeOnce.Do(func() {
		b.logger.Info("closing broker")
		b.cancel() // Signal all loops and workers to stop

		done := make(chan struct{})
		go func() {
			b.wg.Wait() // Wait for background goroutines to exit cleanly
			close(done)
		}()

		select {
		case <-done:
			// All goroutines exited on their own; safe to close taskChan since
			// nothing can still be sending on it.
			close(b.msgChan)
			b.logger.Info("broker closed")
		case <-ctx.Done():
			// Something (most likely the AMQP connection/channel close
			// handshake) is stuck. Give up waiting instead of hanging the
			// whole process forever. We deliberately do NOT close taskChan
			// here: a goroutine may still be alive and could send on it,
			// which would panic if the channel were closed.
			b.logger.Warn("timed out waiting for broker goroutines, forcing shutdown")
		}

		// If manageConnection is stuck (timeout above), it never got to close
		// the connection — do it here.
		b.connMu.Lock()
		conn := b.conn
		b.conn = nil
		b.connMu.Unlock()
		if conn != nil {
			conn.CloseDeadline(time.Now().Add(2 * time.Second))
		}
	})
}

// dial connects to RabbitMQ, retrying every reconnectDelay until it succeeds.
// It returns nil once Close() has been called.
func (b *RabbitMQBroker) dial() *amqp.Connection {
	for {
		b.logger.Info("connecting to RabbitMQ", "url", redact.URL(b.config.URL))
		conn, err := amqp.Dial(b.config.URL)
		if err == nil {
			b.logger.Info("connected to RabbitMQ")
			return conn
		}
		b.logger.Error("connection failed, retrying", "in", reconnectDelay, "err", redact.Err(err))
		select {
		case <-b.ctx.Done():
			return nil
		case <-time.After(reconnectDelay):
		}
	}
}

// manageConnection keeps a connection open until Close(), redialing after a
// drop and (re)starting one consumer per configured queue on each connection.
// It starts from conn when one is given (Connect, which has adopted it) and
// dials first otherwise (Start).
func (b *RabbitMQBroker) manageConnection(conn *amqp.Connection) {
	for {
		if conn == nil {
			if conn = b.dial(); conn == nil {
				return
			}
			b.adopt(conn)
		}

		connCtx, cancelConn := context.WithCancel(b.ctx)
		var workerWg sync.WaitGroup

		for _, q := range b.config.Queues {
			workerWg.Add(1)
			go b.consumeWorker(connCtx, &workerWg, conn, q)
		}

		select {
		case <-b.ctx.Done():
			// Explicit Close() — tear down everything.
			cancelConn()
			workerWg.Wait()
			b.connMu.Lock()
			b.conn = nil
			b.connMu.Unlock()
			conn.CloseDeadline(time.Now().Add(2 * time.Second))
			return
		case <-b.parentCtx.Done():
			// Caller signaled stop (e.g. Ctrl+C). Consumer goroutines will
			// exit on their own via parentCtx; wait for them, then hold the
			// connection open until Close() is called so in-flight tasks can
			// still ack their deliveries. cancelConn only after they have
			// exited: canceling earlier would make them close their channels.
			workerWg.Wait()
			cancelConn()
			<-b.ctx.Done()
			b.connMu.Lock()
			b.conn = nil
			b.connMu.Unlock()
			conn.CloseDeadline(time.Now().Add(2 * time.Second))
			return
		case err := <-conn.NotifyClose(make(chan *amqp.Error, 1)):
			b.logger.Warn("connection lost, reconnecting", "err", err)
			cancelConn()
			workerWg.Wait()
			b.connMu.Lock()
			b.conn = nil
			b.connMu.Unlock()
			conn = nil
		}
	}
}

// consumeWorker consumes queueName on conn until ctx ends (Close) or the
// caller stops consuming (parentCtx), opening a new channel whenever the
// current one closes.
func (b *RabbitMQBroker) consumeWorker(
	ctx context.Context, wg *sync.WaitGroup, conn *amqp.Connection, queueName string,
) {
	defer wg.Done()

	for !b.stopped(ctx) {
		ch, err := b.openConsumerChannel(conn)
		if err != nil {
			b.logger.Error("failed to open consumer channel, retrying",
				"queue", queueName, "in", consumerRetryDelay, "err", err)
			if !b.sleep(ctx, consumerRetryDelay) {
				return
			}
			continue
		}
		if !b.consume(ctx, ch, queueName) {
			return
		}
	}
}

// consumerRetryDelay is how long a consumer waits before trying again after
// failing to open its channel or to subscribe, and before subscribing again
// after RabbitMQ cancels its subscription. A variable so that tests can
// shorten it.
var consumerRetryDelay = 2 * time.Second

// openConsumerChannel opens a channel on conn with the configured prefetch
// count.
func (b *RabbitMQBroker) openConsumerChannel(conn *amqp.Connection) (*amqp.Channel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Qos(b.config.PrefetchCount, 0, false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("set prefetch count: %w", err)
	}
	b.consumerChannelsOpened.Add(1)
	return ch, nil
}

// consume subscribes to queueName on ch and hands its deliveries to msgChan.
// It returns true once ch has closed, for the caller to open a new channel,
// and false when the broker stops.
//
// When RabbitMQ cancels the subscription (for example because the queue was
// deleted), the library closes the deliveries channel but ch stays open.
// consume then subscribes again on ch rather than on a new channel: the
// deliveries workers are still processing can only be acked on ch, and
// abandoning it would leak it until the connection closes.
func (b *RabbitMQBroker) consume(ctx context.Context, ch *amqp.Channel, queueName string) bool {
	chClose := ch.NotifyClose(make(chan *amqp.Error, 1))
	for {
		msgs, err := ch.Consume(queueName, "", false, false, false, false, nil)
		if err != nil {
			// A refusal, such as a missing queue, closes ch; then the caller
			// opens a new one after this wait.
			b.logger.Error("failed to start consumer, retrying",
				"queue", queueName, "in", consumerRetryDelay, "err", err)
			if !b.sleep(ctx, consumerRetryDelay) {
				return b.stop(ctx, ch)
			}
			if ch.IsClosed() {
				return true
			}
			continue
		}
		b.logger.Info("consumer started", "queue", queueName)

		cont, cancelled := b.dispatch(ctx, ch, chClose, msgs, queueName)
		if !cancelled {
			return cont
		}
		b.logger.Warn("RabbitMQ cancelled the consumer, subscribing again",
			"queue", queueName, "in", consumerRetryDelay)
		if !b.sleep(ctx, consumerRetryDelay) {
			return b.stop(ctx, ch)
		}
	}
}

// dispatch hands msgs to msgChan until the subscription ends. cancelled
// reports that RabbitMQ cancelled the subscription while ch stayed open;
// otherwise cont is consume's result: true once ch has closed, false when the
// broker stops.
func (b *RabbitMQBroker) dispatch(
	ctx context.Context, ch *amqp.Channel, chClose <-chan *amqp.Error,
	msgs <-chan amqp.Delivery, queueName string,
) (cont, cancelled bool) {
	for {
		select {
		case <-ctx.Done():
			return b.stop(ctx, ch), false
		case <-b.parentCtx.Done():
			return b.stop(ctx, ch), false
		case err := <-chClose:
			b.logger.Warn("channel closed, rebuilding", "queue", queueName, "err", err)
			return true, false
		case msg, ok := <-msgs:
			if !ok {
				// The library also closes msgs when ch closes: then chClose
				// fires too, and ch reports closed.
				if ch.IsClosed() {
					return true, false
				}
				return false, true
			}
			b.logger.Debug("received message", "queue", queueName, "body", string(msg.Body))

			rawMsg := &RawMessage{
				Queue:         queueName,
				Headers:       msg.Headers,
				Body:          msg.Body,
				ContentType:   msg.ContentType,
				ReplyTo:       msg.ReplyTo,
				CorrelationID: msg.CorrelationId,
				Delivery:      &RabbitMQDelivery{delivery: msg},
			}

			select {
			case b.msgChan <- rawMsg:
			case <-ctx.Done():
				msg.Nack(false, true)
				return b.stop(ctx, ch), false
			case <-b.parentCtx.Done():
				// Nack this message so RabbitMQ requeues it.
				msg.Nack(false, true)
				return b.stop(ctx, ch), false
			case <-chClose:
				return true, false
			}
		}
	}
}

// stopped reports whether the broker is closing (ctx) or the caller has
// stopped consuming (parentCtx).
func (b *RabbitMQBroker) stopped(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	case <-b.parentCtx.Done():
		return true
	default:
		return false
	}
}

// sleep waits for d and reports true, or reports false as soon as the broker
// stops.
func (b *RabbitMQBroker) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-b.parentCtx.Done():
		return false
	case <-t.C:
		return true
	}
}

// stop ends a consumer's use of ch and returns false, for consume to report
// that the broker stopped. On Close (ctx) it closes ch. When the caller only
// stopped consuming (parentCtx), ch stays open so that workers can still ack
// or nack the deliveries they picked up; Close closes it with the
// connection.
func (b *RabbitMQBroker) stop(ctx context.Context, ch *amqp.Channel) bool {
	if ctx.Err() != nil {
		_ = ch.Close()
	}
	return false
}
