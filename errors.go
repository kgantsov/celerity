package celerity

import (
	"fmt"

	"github.com/kgantsov/celerity/internal/broker"
)

type RetryError struct {
	Err        error
	MaxRetries int8
}

func (e *RetryError) Error() string {
	return e.Err.Error()
}

func (e *RetryError) GetMaxRetries() int8 {
	return e.MaxRetries
}

var (
	// ErrClosed is returned by Client.Publish after Client.Close, and by
	// GetResult with an amqp:// result backend.
	ErrClosed = broker.ErrClosed
	// ErrNotConnected is returned by Client.Publish before Client.Connect,
	// while the client is reconnecting after losing the broker, and when the
	// connection drops during the publish; with an amqp:// result backend,
	// GetResult returns it in the same cases. The
	// client keeps reconnecting in the background, so a later Publish may
	// succeed; ErrClosed, in contrast, is final.
	ErrNotConnected = broker.ErrNotConnected
	// ErrBlocked is returned by Client.Publish while RabbitMQ blocks the
	// connection because of a memory or disk alarm. Like ErrNotConnected it
	// is temporary: publishes work again once RabbitMQ lifts the block.
	ErrBlocked = broker.ErrBlocked
	// ErrNotConfirmed is returned by Client.Publish with publisher confirms
	// on (WithClientPublisherConfirms) when RabbitMQ nacks the task or the
	// channel closes before RabbitMQ confirms it. The task may or may not
	// have been delivered. Publishes share one channel, so a refused declare
	// of another queue (a *QueueDeclareError), which closes the channel,
	// also fails the confirms still pending on it.
	ErrNotConfirmed = broker.ErrNotConfirmed
	// ErrMessageTooLarge is returned by Client.Publish, without sending, for
	// a task whose message body is larger than WithClientMaxMessageSize
	// allows.
	ErrMessageTooLarge = broker.ErrMessageTooLarge
)

// QueueDeclareError is returned by Client.Publish when declaring the
// destination queue fails (see WithClientDeclareQueues), typically because
// the queue already exists with different arguments or the RabbitMQ user may
// not configure it. Match it with errors.As.
type QueueDeclareError struct {
	Queue string
	Err   error
}

func (e *QueueDeclareError) Error() string {
	msg := fmt.Sprintf("declare queue %q: %v", e.Queue, e.Err)
	switch {
	case broker.IsPreconditionFailed(e.Err):
		msg += " (the queue exists with different arguments, such as another " +
			"queue type: declare it with the matching type via WithClientQueueType " +
			"or WithClientQueueTypeFor, or turn declaring off with " +
			"WithClientDeclareQueues(false))"
	case broker.IsAccessRefused(e.Err):
		msg += " (typically the RabbitMQ user lacks configure permission on the " +
			"queue: grant it, or turn declaring off with WithClientDeclareQueues(false) " +
			"and declare the queue elsewhere; names starting with \"amq.\" are " +
			"reserved and always refused)"
	}
	return msg
}

func (e *QueueDeclareError) Unwrap() error { return e.Err }
