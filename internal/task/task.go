package task

type Deliverable interface {
	Ack(multiple bool) error
	Nack(multiple bool) error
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
	// expires, custom headers, ...) as Celery's Task.retry does. Nil for a
	// task published here.
	Headers map[string]any
}
