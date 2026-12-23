package task

type Deliverable interface {
	Ack(multiple bool) error
	// Nack returns the message to its queue for redelivery.
	Nack(multiple bool) error
	// Reject drops the message, or dead-letters it when the queue has a
	// dead-letter exchange, without redelivery.
	Reject() error
}

// Retryable is implemented by errors that want to be retried. The worker
// checks for this interface; plain errors are not retried.
type Retryable interface {
	error
	GetMaxRetries() int8
}

type Task struct {
	QueueName     string
	ReplyTo       string
	CorrelationId string
	ID            string
	Task          string
	Args          []any
	Kwargs        map[string]any
	Delivery      Deliverable
	RetryCount    int8
	// Headers are the headers of the message the task arrived in, kept so
	// that a retry republishes them (root_id, parent_id, group, timelimit,
	// expires, custom headers, ...) as Celery's Task.retry does. For a task
	// the client publishes, they are its custom headers and lineage, if any.
	Headers map[string]any
}
