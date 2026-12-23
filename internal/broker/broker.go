package broker

import (
	"context"
	"errors"
	"fmt"

	"github.com/kgantsov/celerity/internal/task"
	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQDelivery struct {
	delivery amqp.Delivery
}

func (d *RabbitMQDelivery) Ack(multiple bool) error {
	return d.delivery.Ack(multiple)
}

func (d *RabbitMQDelivery) Nack(multiple bool) error {
	return d.delivery.Nack(multiple, true)
}

func (d *RabbitMQDelivery) Reject() error {
	return d.delivery.Reject(false)
}

type RawMessage struct {
	Queue       string
	Headers     map[string]any
	Body        []byte
	ContentType string
	// ContentEncoding is the AMQP content-encoding property (Celery sends
	// "utf-8" for JSON bodies).
	ContentEncoding string
	ReplyTo         string
	CorrelationID   string
	Delivery        task.Deliverable
}

type BrokerConfig struct {
	URL           string
	Queues        []string
	PrefetchCount int
	// DeclareQueues makes PublishMessage declare the destination queue
	// (durable, not auto-delete) before the first publish to it on each
	// channel, the way Celery's producer does with task_create_missing_queues.
	DeclareQueues bool
	// QueueType is the RabbitMQ queue type used when declaring a queue that
	// has no entry in QueueTypes: "classic" (or empty) sends no x-queue-type
	// argument, as Celery does; "quorum" and "stream" send x-queue-type.
	QueueType string
	// QueueTypes overrides QueueType for individual queues, by queue name.
	QueueTypes map[string]string
	// PublisherConfirms puts the publish channel in confirm mode, so that
	// PublishMessage returns only once RabbitMQ has taken responsibility for
	// the message, and ErrNotConfirmed when it has not.
	PublisherConfirms bool
	// MaxMessageSize makes PublishMessage refuse a message whose body is
	// larger, in bytes, with ErrMessageTooLarge, before sending it. RabbitMQ
	// rejects a message over its max_message_size by closing the channel,
	// which without confirms drops the message silently, along with
	// publishes sent on the shared channel before the client notices. Zero
	// or less turns the check off.
	MaxMessageSize int
}

var (
	// ErrClosed is returned by PublishMessage after Close.
	ErrClosed = errors.New("broker is closed")
	// ErrNotConnected is returned by PublishMessage while there is no
	// connection, such as while reconnecting after a drop, and when the
	// connection drops during the publish.
	ErrNotConnected = errors.New("not connected to the broker")
	// ErrBlocked is returned by PublishMessage while RabbitMQ blocks the
	// connection because of a memory or disk alarm.
	ErrBlocked = errors.New("connection blocked by RabbitMQ (memory or disk alarm)")
	// ErrNotConfirmed is returned by PublishMessage with PublisherConfirms
	// when RabbitMQ nacks the message or the channel closes before RabbitMQ
	// confirms it. The message may or may not have been delivered. Publishes
	// share one channel, so a refused declare of another queue, which closes
	// the channel, also fails the confirms still pending on it.
	ErrNotConfirmed = errors.New("publish not confirmed by the broker")
	// ErrMessageTooLarge is returned by PublishMessage, without sending, for a
	// message whose body is larger than MaxMessageSize.
	ErrMessageTooLarge = errors.New("message too large")
)

// Queue types RabbitMQ supports.
const (
	QueueTypeClassic = "classic"
	QueueTypeQuorum  = "quorum"
	QueueTypeStream  = "stream"
)

// ValidateQueueType reports an error for a queue type RabbitMQ doesn't know.
// An empty type is valid and means classic.
func ValidateQueueType(t string) error {
	switch t {
	case "", QueueTypeClassic, QueueTypeQuorum, QueueTypeStream:
		return nil
	default:
		return fmt.Errorf(
			"invalid queue type %q: valid types are %q, %q and %q",
			t, QueueTypeClassic, QueueTypeQuorum, QueueTypeStream,
		)
	}
}

// queueArgs returns the declare arguments for queue under this config: nil
// for a classic queue, so that it matches a queue declared without
// arguments, and x-queue-type otherwise.
func (c BrokerConfig) queueArgs(queue string) amqp.Table {
	t, ok := c.QueueTypes[queue]
	if !ok {
		t = c.QueueType
	}
	if t == "" || t == QueueTypeClassic {
		return nil
	}
	return amqp.Table{"x-queue-type": t}
}

type BackendConfig struct {
	URL string
}

// QueueDeclareError is returned by PublishMessage when declaring the
// destination queue fails, typically because the queue already exists with
// different arguments (RabbitMQ answers PRECONDITION_FAILED) or the user may
// not configure it (ACCESS_REFUSED). The client turns it into the public
// celerity.QueueDeclareError, which adds a hint naming the client options.
type QueueDeclareError struct {
	Queue string
	Err   error
}

func (e *QueueDeclareError) Error() string {
	return fmt.Sprintf("declare queue %q: %v", e.Queue, e.Err)
}

func (e *QueueDeclareError) Unwrap() error { return e.Err }

// IsPreconditionFailed reports whether RabbitMQ refused a declare because the
// queue exists with different arguments, such as another queue type.
func IsPreconditionFailed(err error) bool {
	return hasCode(err, amqp.PreconditionFailed)
}

// IsAccessRefused reports whether RabbitMQ refused a declare because the user
// lacks configure permission on the queue.
func IsAccessRefused(err error) bool {
	return hasCode(err, amqp.AccessRefused)
}

// IsRefusal reports whether err is RabbitMQ refusing a request on a channel
// (a channel exception), as opposed to the connection failing under it.
func IsRefusal(err error) bool {
	for _, code := range []int{amqp.AccessRefused, amqp.NotFound, amqp.ResourceLocked, amqp.PreconditionFailed} {
		if hasCode(err, code) {
			return true
		}
	}
	return false
}

func hasCode(err error, code int) bool {
	amqpErr, ok := errors.AsType[*amqp.Error](err)
	return ok && amqpErr.Code == code
}

// Publisher is the minimal interface for sending tasks to a broker.
// Implementations only need a connection — no consumer goroutines required.
type Publisher interface {
	PublishMessage(ctx context.Context, msg *RawMessage) error
	Close(ctx context.Context)
}

// Broker is the full consumer+publisher interface used by the worker.
// Start establishes the connection and spawns consumer goroutines;
// Close tears everything down.
type Broker interface {
	Start()
	GetMessage(ctx context.Context) (*RawMessage, error)
	PublishMessage(ctx context.Context, msg *RawMessage) error
	Close(ctx context.Context)
}
