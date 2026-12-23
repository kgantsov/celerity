package broker

import (
	"context"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestBrokerConfig_queueArgs(t *testing.T) {
	cfg := BrokerConfig{
		QueueType: QueueTypeQuorum,
		QueueTypes: map[string]string{
			"legacy": QueueTypeClassic,
			"events": QueueTypeStream,
		},
	}
	tests := []struct {
		name  string
		cfg   BrokerConfig
		queue string
		want  amqp.Table
	}{
		{"default type is classic: no arguments", BrokerConfig{}, "celery", nil},
		{"explicit classic: no arguments", BrokerConfig{QueueType: QueueTypeClassic}, "celery", nil},
		{"client-wide quorum", cfg, "celery", amqp.Table{"x-queue-type": "quorum"}},
		{"per-queue classic overrides quorum", cfg, "legacy", nil},
		{"per-queue stream", cfg, "events", amqp.Table{"x-queue-type": "stream"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.cfg.queueArgs(tt.queue))
		})
	}
}

func TestValidateQueueType(t *testing.T) {
	for _, valid := range []string{"", "classic", "quorum", "stream"} {
		assert.NoError(t, ValidateQueueType(valid), valid)
	}
	err := ValidateQueueType("Quorum")
	assert.ErrorContains(t, err, `invalid queue type "Quorum"`)
}

func newUnconnectedBroker(t *testing.T) *RabbitMQBroker {
	t.Helper()
	b := NewRabbitMQBroker(context.Background(), slog.Default(), BrokerConfig{URL: "amqp://127.0.0.1:1/"})
	t.Cleanup(func() { b.Close(context.Background()) })
	return b
}

func TestRabbitMQBroker_PublishMessage_notConnected(t *testing.T) {
	b := newUnconnectedBroker(t)

	err := b.PublishMessage(context.Background(), &RawMessage{Queue: "q"})

	assert.ErrorIs(t, err, ErrNotConnected)
}

func TestRabbitMQBroker_PublishMessage_afterClose(t *testing.T) {
	b := newUnconnectedBroker(t)
	b.Close(context.Background())

	err := b.PublishMessage(context.Background(), &RawMessage{Queue: "q"})

	assert.ErrorIs(t, err, ErrClosed)
	assert.NotErrorIs(t, err, ErrNotConnected, "closed for good is told apart from reconnecting")
}

func TestRabbitMQBroker_PublishMessage_contextDone(t *testing.T) {
	b := newUnconnectedBroker(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := b.PublishMessage(ctx, &RawMessage{Queue: "q"})

	assert.ErrorIs(t, err, context.Canceled)
}

func TestRabbitMQBroker_PublishMessage_blocked(t *testing.T) {
	b := newUnconnectedBroker(t)
	b.blockedConn.Store(&amqp.Connection{})

	err := b.PublishMessage(context.Background(), &RawMessage{Queue: "q"})

	assert.ErrorIs(t, err, ErrBlocked)
}

func TestRabbitMQBroker_PublishMessage_maxMessageSize(t *testing.T) {
	tests := []struct {
		name    string
		limit   int
		bodyLen int
		want    error
	}{
		// ErrNotConnected means the message passed the check: the broker is
		// not connected.
		{"over the limit is refused", 10, 11, ErrMessageTooLarge},
		{"at the limit is sent", 10, 10, ErrNotConnected},
		{"zero turns the check off", 0, 1 << 20, ErrNotConnected},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := NewRabbitMQBroker(context.Background(), slog.Default(),
				BrokerConfig{URL: "amqp://127.0.0.1:1/", MaxMessageSize: tt.limit})
			t.Cleanup(func() { b.Close(context.Background()) })

			err := b.PublishMessage(context.Background(), &RawMessage{Queue: "q", Body: make([]byte, tt.bodyLen)})

			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestRabbitMQBroker_watchBlocked(t *testing.T) {
	b := newUnconnectedBroker(t)
	conn := &amqp.Connection{}
	blockings := make(chan amqp.Blocking)
	done := make(chan struct{})
	go func() {
		b.watchBlocked(conn, blockings)
		close(done)
	}()

	blockings <- amqp.Blocking{Active: true, Reason: "low on memory"}
	assert.Eventually(t, b.isBlocked, time.Second, 10*time.Millisecond, "blocked")

	blockings <- amqp.Blocking{Active: false}
	assert.Eventually(t, func() bool { return !b.isBlocked() }, time.Second, 10*time.Millisecond, "unblocked")

	// The library closes blockings when the connection closes: that lifts a
	// block, since the next connection starts unblocked.
	blockings <- amqp.Blocking{Active: true, Reason: "low on disk"}
	close(blockings)
	<-done
	assert.False(t, b.isBlocked())
}

func TestRabbitMQBroker_watchBlocked_endingDoesNotLiftAnotherConnectionsBlock(t *testing.T) {
	b := newUnconnectedBroker(t)
	oldConn, newConn := &amqp.Connection{}, &amqp.Connection{}
	b.blockedConn.Store(newConn) // the new connection is already blocked
	blockings := make(chan amqp.Blocking)
	close(blockings) // the old connection closes

	b.watchBlocked(oldConn, blockings)

	assert.True(t, b.isBlocked())
}

func TestRabbitMQBroker_PublishMessage_returnsAtDeadlineWhileAnotherPublishIsStuck(t *testing.T) {
	b := newUnconnectedBroker(t)
	b.pubLock <- struct{}{} // a publish stuck in a network call, holding the lock
	defer func() { <-b.pubLock }()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := b.PublishMessage(ctx, &RawMessage{Queue: "q"})

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)
}

func TestRabbitMQBroker_Close_endsPublishesWaitingForTheLock(t *testing.T) {
	b := newUnconnectedBroker(t)
	b.pubLock <- struct{}{} // a publish stuck in a network call, holding the lock
	defer func() { <-b.pubLock }()
	// send, not PublishMessage, whose fast path would return ErrClosed
	// without waiting if Close won the race to run first.
	errs := make(chan error, 1)
	go func() {
		_, err := b.send(context.Background(), &RawMessage{Queue: "q"})
		errs <- err
	}()

	closed := make(chan struct{})
	go func() {
		b.Close(context.Background())
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(time.Second):
		require.Fail(t, "Close waited for the publish lock")
	}
	select {
	case err := <-errs:
		assert.ErrorIs(t, err, ErrClosed)
	case <-time.After(time.Second):
		require.Fail(t, "the waiting publish did not end on Close")
	}
}

// When the lock frees just as the caller gives up, select may take the lock:
// send must still see the done ctx and not publish. Repeated, since which
// case select picks is random.
func TestRabbitMQBroker_send_callerGaveUpAsTheLockFreed(t *testing.T) {
	b := newUnconnectedBroker(t)
	for range 200 {
		b.pubLock <- struct{}{} // a publish ahead of this one holds the lock
		ctx, cancel := context.WithCancel(context.Background())
		errs := make(chan error, 1)
		go func() {
			_, err := b.send(ctx, &RawMessage{Queue: "q"})
			errs <- err
		}()

		cancel()
		<-b.pubLock

		// Not ErrNotConnected, which means it went on to publish.
		require.ErrorIs(t, <-errs, context.Canceled)
	}
}
