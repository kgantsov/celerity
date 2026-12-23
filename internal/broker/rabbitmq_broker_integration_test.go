//go:build integration

// Integration tests for RabbitMQBroker's publish path. They need a RabbitMQ
// with the management plugin (docker-compose.yml provides one) and an admin
// user able to create users. Each test publishes as its own throwaway user,
// so forcing a reconnect closes only that user's connections.
//
//	CELERITY_AMQP_URL (default amqp://guest:guest@localhost:5672/)
//	CELERITY_MGMT_URL (default http://guest:guest@localhost:15672)
//
//	go test -tags integration ./internal/broker/
package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

var (
	amqpURL = envOr("CELERITY_AMQP_URL", "amqp://guest:guest@localhost:5672/")
	mgmtURL = envOr("CELERITY_MGMT_URL", "http://guest:guest@localhost:15672")
)

// newPublisher returns a connected publish-only broker, closed at test end,
// that connects as its own user so closeConnections can target it.
func newPublisher(t *testing.T, declare bool) (*RabbitMQBroker, string) {
	t.Helper()
	return newPublisherWith(t, BrokerConfig{DeclareQueues: declare})
}

// newPublisherWith is newPublisher with a full config; its URL is replaced.
func newPublisherWith(t *testing.T, cfg BrokerConfig) (*RabbitMQBroker, string) {
	t.Helper()
	user, userURL := testUser(t)
	cfg.URL = userURL
	b := NewRabbitMQBroker(context.Background(), slog.Default(), cfg)
	require.NoError(t, b.Connect())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		b.Close(ctx)
	})
	return b, user
}

// testUserPassword is the password testUser gives its users.
const testUserPassword = "it-password"

// setPassword creates RabbitMQ user name, or changes its password.
func setPassword(t *testing.T, name, password string) {
	t.Helper()
	mgmt(t, http.MethodPut, "/api/users/"+name,
		map[string]any{"password": password, "tags": ""}, nil)
}

// testUser creates a RabbitMQ user with full rights on the default vhost,
// deleted at test end, and returns its name and an AMQP URL for it.
func testUser(t *testing.T) (string, string) {
	t.Helper()
	name := "celerity-it-" + uuid.NewString()[:8]
	const password = testUserPassword
	setPassword(t, name, password)
	t.Cleanup(func() { mgmt(t, http.MethodDelete, "/api/users/"+name, nil, nil) })
	mgmt(t, http.MethodPut, "/api/permissions/%2F/"+name,
		map[string]any{"configure": ".*", "write": ".*", "read": ".*"}, nil)

	u, err := url.Parse(amqpURL)
	require.NoError(t, err)
	u.User = url.UserPassword(name, password)
	return name, u.String()
}

// adminChannel opens a separate connection for setting up and inspecting
// queues, closed at test end.
func adminChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(amqpURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)
	return ch
}

func testQueue(t *testing.T) string {
	t.Helper()
	name := "celerity-it-" + uuid.NewString()
	t.Cleanup(func() {
		conn, err := amqp.Dial(amqpURL)
		if err != nil {
			return
		}
		defer conn.Close()
		if ch, err := conn.Channel(); err == nil {
			_, _ = ch.QueueDelete(name, false, false, false)
		}
	})
	return name
}

func testMessage(queue string) *RawMessage {
	return &RawMessage{
		Queue:           queue,
		Headers:         map[string]any{"id": "id-1", "task": "tasks.add"},
		Body:            []byte(`[[1,2],{},{}]`),
		ContentType:     "application/json",
		ContentEncoding: "utf-8",
		CorrelationID:   "id-1",
	}
}

// publishChannelsOpened reads b.channelsOpened under the lock that guards it.
func publishChannelsOpened(b *RabbitMQBroker) int {
	b.pubLock <- struct{}{}
	defer func() { <-b.pubLock }()
	return b.channelsOpened
}

// waitReconnected waits until b holds an open connection other than before.
func waitReconnected(t *testing.T, b *RabbitMQBroker, before *amqp.Connection) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		conn := currentConn(b)
		require.NotNil(c, conn)
		// Not assert.NotSame: it formats both connections by reflection,
		// racing with the library's goroutines that write their fields.
		assert.True(c, conn != before, "still the old connection")
		assert.False(c, conn.IsClosed())
	}, 15*time.Second, 100*time.Millisecond, "broker did not reconnect")
}

// getMessage fetches one message from queue, waiting briefly for it to be
// routed.
func getMessage(t *testing.T, ch *amqp.Channel, queue string) amqp.Delivery {
	t.Helper()
	var msg amqp.Delivery
	// EventuallyWithT, not Eventually: the condition runs off the test
	// goroutine, where a require on t must not be called.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		m, ok, err := ch.Get(queue, true)
		require.NoError(c, err)
		require.True(c, ok, "no message on %q", queue)
		msg = m
	}, 5*time.Second, 50*time.Millisecond)
	return msg
}

// helper marks the caller as a test helper when t supports it (*testing.T
// does, *assert.CollectT does not).
func helper(t require.TestingT) {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
}

// mgmtDo calls the management API and returns the response status code. t
// may be an *assert.CollectT, so it can run inside EventuallyWithT.
func mgmtDo(t require.TestingT, method, path string, body, out any) int {
	helper(t)
	u, err := url.Parse(mgmtURL)
	require.NoError(t, err)
	pass, _ := u.User.Password()
	user := u.User.Username()
	u.User = nil

	var reqBody bytes.Buffer
	if body != nil {
		require.NoError(t, json.NewEncoder(&reqBody).Encode(body))
	}
	req, err := http.NewRequest(method, u.String()+path, &reqBody)
	require.NoError(t, err)
	req.SetBasicAuth(user, pass)
	req.Header.Set("Content-Type", "application/json")
	req.Close = true // no idle keep-alive connections for goleak to flag
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	if out != nil && resp.StatusCode < 300 {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(out))
	}
	return resp.StatusCode
}

// mgmt calls the management API and fails the test on a non-2xx answer.
func mgmt(t require.TestingT, method, path string, body, out any) {
	helper(t)
	status := mgmtDo(t, method, path, body, out)
	require.Less(t, status, 300, "%s %s: HTTP %d", method, path, status)
}

// closeConnections makes the server close user's open connections, as a
// broker restart or network failure would. The management API lists a
// connection a few seconds after it opens, and keeps listing a closed one
// for a while, so it polls until it has closed at least one live connection.
func closeConnections(t *testing.T, user string) {
	t.Helper()
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		var conns []struct {
			Name string `json:"name"`
			User string `json:"user"`
		}
		mgmt(ct, http.MethodGet, "/api/connections?columns=name,user", nil, &conns)
		closed := false
		for _, c := range conns {
			if c.User != user {
				continue
			}
			// 404 means it was already gone: a stale listing.
			if mgmtDo(ct, http.MethodDelete, "/api/connections/"+url.PathEscape(c.Name), nil, nil) < 300 {
				closed = true
			}
		}
		assert.True(ct, closed, "no open connection for user %q", user)
	}, 20*time.Second, 250*time.Millisecond)
}

func currentConn(b *RabbitMQBroker) *amqp.Connection {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	return b.conn
}

func TestRabbitMQBroker_PublishMessage_persistentWithProperties(t *testing.T) {
	b, _ := newPublisher(t, true)
	q := testQueue(t)

	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

	msg := getMessage(t, adminChannel(t), q)
	assert.Equal(t, amqp.Persistent, msg.DeliveryMode)
	assert.Equal(t, "application/json", msg.ContentType)
	assert.Equal(t, "utf-8", msg.ContentEncoding)
	assert.Equal(t, "id-1", msg.CorrelationId)
	assert.Equal(t, "tasks.add", msg.Headers["task"])
	assert.JSONEq(t, `[[1,2],{},{}]`, string(msg.Body))
}

func TestRabbitMQBroker_PublishMessage_reusesOneChannel(t *testing.T) {
	b, _ := newPublisher(t, true)
	q := testQueue(t)

	for range 20 {
		require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
	}

	assert.Equal(t, 1, publishChannelsOpened(b))
}

func TestRabbitMQBroker_PublishMessage_reconnectsAfterServerClose(t *testing.T) {
	b, user := newPublisher(t, true)
	q := testQueue(t)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
	before := currentConn(b)

	closeConnections(t, user)

	waitReconnected(t, b, before)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
	assert.Equal(t, 2, publishChannelsOpened(b), "a new channel on the new connection")
}

func TestRabbitMQBroker_PublishMessage_declaresQueueOncePerChannel(t *testing.T) {
	b, user := newPublisher(t, true)
	q := testQueue(t)
	admin := adminChannel(t)

	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

	var info struct {
		Durable    bool `json:"durable"`
		AutoDelete bool `json:"auto_delete"`
	}
	mgmt(t, http.MethodGet, "/api/queues/%2F/"+url.PathEscape(q), nil, &info)
	assert.True(t, info.Durable)
	assert.False(t, info.AutoDelete)

	// Delete the queue behind the broker's back. The declare is cached, so the
	// next publish does not recreate it and the message is dropped.
	_, err := admin.QueueDelete(q, false, false, false)
	require.NoError(t, err)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
	_, err = admin.QueueDeclarePassive(q, true, false, false, false, nil)
	require.Error(t, err, "queue was declared again on the same channel")

	// A new connection (and channel) starts with an empty cache.
	before := currentConn(b)
	closeConnections(t, user)
	waitReconnected(t, b, before)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

	admin = adminChannel(t)
	msg := getMessage(t, admin, q)
	assert.Equal(t, "id-1", msg.CorrelationId)
}

func TestRabbitMQBroker_PublishMessage_declareConflict(t *testing.T) {
	q := testQueue(t)
	admin := adminChannel(t)
	_, err := admin.QueueDeclare(q, true, false, false, false, amqp.Table{
		"x-max-priority": int32(10),
	})
	require.NoError(t, err)

	t.Run("declaring fails with QueueDeclareError", func(t *testing.T) {
		b, _ := newPublisher(t, true)

		err := b.PublishMessage(t.Context(), testMessage(q))

		var declErr *QueueDeclareError
		require.ErrorAs(t, err, &declErr)
		assert.Equal(t, q, declErr.Queue)
		assert.Contains(t, err.Error(), "PRECONDITION_FAILED")
		assert.Equal(t, 1, publishChannelsOpened(b), "failed publishes are not retried")
	})

	t.Run("the next publish opens a new channel", func(t *testing.T) {
		b, _ := newPublisher(t, true)
		require.Error(t, b.PublishMessage(t.Context(), testMessage(q)))

		other := testQueue(t)
		require.NoError(t, b.PublishMessage(t.Context(), testMessage(other)))

		assert.Equal(t, 2, publishChannelsOpened(b), "the refused declare closed the first channel")
		msg := getMessage(t, adminChannel(t), other)
		assert.Equal(t, "id-1", msg.CorrelationId)
	})

	t.Run("declaring off publishes into the existing queue", func(t *testing.T) {
		b, _ := newPublisher(t, false)

		require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

		msg := getMessage(t, admin, q)
		assert.Equal(t, "id-1", msg.CorrelationId)
	})
}

type queueInfo struct {
	Type    string `json:"type"`
	Durable bool   `json:"durable"`
}

func getQueueInfo(t *testing.T, queue string) queueInfo {
	t.Helper()
	var info queueInfo
	mgmt(t, http.MethodGet, "/api/queues/%2F/"+url.PathEscape(queue), nil, &info)
	return info
}

func TestRabbitMQBroker_PublishMessage_declaresQueueType(t *testing.T) {
	tests := []struct {
		name      string
		queueType string
		wantType  string
	}{
		// What is sent (no argument for classic) is covered by
		// TestBrokerConfig_queueArgs: the management API reports type
		// "classic" for a queue declared without x-queue-type.
		{"default is classic", "", "classic"},
		{"explicit classic", QueueTypeClassic, "classic"},
		{"quorum", QueueTypeQuorum, "quorum"},
		{"stream", QueueTypeStream, "stream"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, _ := newPublisherWith(t, BrokerConfig{DeclareQueues: true, QueueType: tt.queueType})
			q := testQueue(t)

			require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

			info := getQueueInfo(t, q)
			assert.Equal(t, tt.wantType, info.Type)
			assert.True(t, info.Durable)
			if tt.wantType != QueueTypeStream { // streams don't support basic.get
				msg := getMessage(t, adminChannel(t), q)
				assert.Equal(t, "id-1", msg.CorrelationId)
			}
		})
	}
}

func TestRabbitMQBroker_PublishMessage_perQueueTypeOverride(t *testing.T) {
	legacy, current := testQueue(t), testQueue(t)
	b, _ := newPublisherWith(t, BrokerConfig{
		DeclareQueues: true,
		QueueType:     QueueTypeQuorum,
		QueueTypes:    map[string]string{legacy: QueueTypeClassic},
	})

	require.NoError(t, b.PublishMessage(t.Context(), testMessage(legacy)))
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(current)))

	assert.Equal(t, "classic", getQueueInfo(t, legacy).Type)
	assert.Equal(t, "quorum", getQueueInfo(t, current).Type)
}

func TestRabbitMQBroker_PublishMessage_queueTypeMismatch(t *testing.T) {
	q := testQueue(t)
	_, err := adminChannel(t).QueueDeclare(q, true, false, false, false, amqp.Table{
		"x-queue-type": "quorum",
	})
	require.NoError(t, err)

	t.Run("classic declare of a quorum queue fails", func(t *testing.T) {
		b, _ := newPublisherWith(t, BrokerConfig{DeclareQueues: true})

		err := b.PublishMessage(t.Context(), testMessage(q))

		require.ErrorAs(t, err, new(*QueueDeclareError))
		assert.Contains(t, err.Error(), "inequivalent arg 'x-queue-type'")
	})

	t.Run("matching type publishes", func(t *testing.T) {
		b, _ := newPublisherWith(t, BrokerConfig{DeclareQueues: true, QueueType: QueueTypeQuorum})

		require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

		msg := getMessage(t, adminChannel(t), q)
		assert.Equal(t, "id-1", msg.CorrelationId)
	})
}

func TestRabbitMQBroker_Connect_unreachable(t *testing.T) {
	b := NewRabbitMQBroker(context.Background(), slog.Default(), BrokerConfig{
		URL: "amqp://guest:guest@127.0.0.1:1/",
	})
	err := b.Connect()
	require.Error(t, err)
	assert.NotContains(t, fmt.Sprint(err), "guest:guest")
}

func TestRabbitMQBroker_PublishMessage_whileDisconnected(t *testing.T) {
	b, user := newPublisher(t, true)
	q := testQueue(t)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))

	// Lock the user out so that redials fail, then drop its connection: the
	// broker stays disconnected until the password is restored.
	setPassword(t, user, "locked-out")
	closeConnections(t, user)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		// Not assert.Nil: it would format a live connection by reflection.
		assert.True(c, currentConn(b) == nil, "still connected")
	}, 10*time.Second, 50*time.Millisecond, "broker did not notice the drop")

	start := time.Now()
	err := b.PublishMessage(t.Context(), testMessage(q))
	assert.ErrorIs(t, err, ErrNotConnected)
	assert.Less(t, time.Since(start), time.Second, "publish must fail fast, not block")

	setPassword(t, user, testUserPassword)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, b.PublishMessage(t.Context(), testMessage(q)))
	}, 3*reconnectDelay, 100*time.Millisecond, "broker did not reconnect")
}

func TestRabbitMQBroker_PublishMessage_confirms(t *testing.T) {
	t.Run("confirmed publishes succeed", func(t *testing.T) {
		b, _ := newPublisherWith(t, BrokerConfig{DeclareQueues: true, PublisherConfirms: true})
		q := testQueue(t)

		for range 10 {
			require.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
		}

		msg := getMessage(t, adminChannel(t), q)
		assert.Equal(t, "id-1", msg.CorrelationId)
	})

	t.Run("a nacked publish returns ErrNotConfirmed", func(t *testing.T) {
		// A full queue that rejects new messages makes RabbitMQ nack them.
		q := testQueue(t)
		_, err := adminChannel(t).QueueDeclare(q, true, false, false, false, amqp.Table{
			"x-max-length": int32(0),
			"x-overflow":   "reject-publish",
		})
		require.NoError(t, err)
		b, _ := newPublisherWith(t, BrokerConfig{PublisherConfirms: true})

		err = b.PublishMessage(t.Context(), testMessage(q))

		assert.ErrorIs(t, err, ErrNotConfirmed)
	})

	t.Run("without confirms the same publish reports success", func(t *testing.T) {
		q := testQueue(t)
		_, err := adminChannel(t).QueueDeclare(q, true, false, false, false, amqp.Table{
			"x-max-length": int32(0),
			"x-overflow":   "reject-publish",
		})
		require.NoError(t, err)
		b, _ := newPublisherWith(t, BrokerConfig{})

		assert.NoError(t, b.PublishMessage(t.Context(), testMessage(q)))
	})
}

func TestRabbitMQBroker_PublishMessage_abandonedWhileQueuedIsNotSent(t *testing.T) {
	b, _ := newPublisher(t, true)
	q := testQueue(t)
	require.NoError(t, b.PublishMessage(t.Context(), testMessage(q))) // declares q
	admin := adminChannel(t)
	getMessage(t, admin, q) // empty the queue again

	// Another publish is stuck holding the lock; this caller gives up.
	b.pubLock <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := b.PublishMessage(ctx, testMessage(q))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// Once the lock frees, the abandoned publish must be skipped, not sent.
	<-b.pubLock
	assert.Never(t, func() bool {
		info, err := admin.QueueDeclarePassive(q, true, false, false, false, nil)
		return err == nil && info.Messages > 0
	}, 500*time.Millisecond, 50*time.Millisecond, "the abandoned publish was sent")
}

// newConsumer starts a broker consuming queue as a throwaway user, with
// consumerRetryDelay set to retryDelay for the test.
func newConsumer(t *testing.T, queue string, retryDelay time.Duration) *RabbitMQBroker {
	t.Helper()
	delay := consumerRetryDelay
	consumerRetryDelay = retryDelay
	t.Cleanup(func() { consumerRetryDelay = delay }) // runs after Close below

	_, userURL := testUser(t)
	b := NewRabbitMQBroker(context.Background(), slog.Default(), BrokerConfig{
		URL: userURL, Queues: []string{queue}, PrefetchCount: 1,
	})
	b.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		b.Close(ctx)
	})
	return b
}

// consumeOne waits for the next message b consumes and acks it.
func consumeOne(t *testing.T, b *RabbitMQBroker) *RawMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	msg, err := b.GetMessage(ctx)
	require.NoError(t, err)
	require.NoError(t, msg.Delivery.Ack(false))
	return msg
}

func publishTo(t *testing.T, admin *amqp.Channel, queue, body string) {
	t.Helper()
	require.NoError(t, admin.PublishWithContext(t.Context(), "", queue, false, false,
		amqp.Publishing{Body: []byte(body)}))
}

// RabbitMQ cancels a consumer when its queue is deleted. The consumer then
// subscribes again on the same channel, which stays open so that deliveries
// in flight can still be acked, instead of abandoning it.
func TestRabbitMQBroker_consume_cancelledConsumerSubscribesAgainOnItsChannel(t *testing.T) {
	q := testQueue(t)
	admin := adminChannel(t)
	_, err := admin.QueueDeclare(q, true, false, false, false, nil)
	require.NoError(t, err)
	b := newConsumer(t, q, 500*time.Millisecond)

	publishTo(t, admin, q, "before")
	assert.Equal(t, "before", string(consumeOne(t, b).Body))

	// Delete and recreate the queue before the consumer subscribes again.
	_, err = admin.QueueDelete(q, false, false, false)
	require.NoError(t, err)
	_, err = admin.QueueDeclare(q, true, false, false, false, nil)
	require.NoError(t, err)

	publishTo(t, admin, q, "after")
	assert.Equal(t, "after", string(consumeOne(t, b).Body))
	assert.EqualValues(t, 1, b.consumerChannelsOpened.Load(), "subscribed again on the same channel")
}

// A consumer whose queue is missing keeps retrying at its delay, without a
// hot loop, and starts consuming once the queue exists.
func TestRabbitMQBroker_consume_missingQueueIsRetried(t *testing.T) {
	q := testQueue(t) // not declared yet
	admin := adminChannel(t)
	b := newConsumer(t, q, 200*time.Millisecond)

	time.Sleep(time.Second)
	// Each failed subscribe closes its channel (404), so each retry opens one.
	opened := b.consumerChannelsOpened.Load()
	assert.GreaterOrEqual(t, opened, int64(2), "retried")
	assert.LessOrEqual(t, opened, int64(8), "waits between attempts")

	_, err := admin.QueueDeclare(q, true, false, false, false, nil)
	require.NoError(t, err)
	publishTo(t, admin, q, "hello")
	assert.Equal(t, "hello", string(consumeOne(t, b).Body))
}

// Close does not wait out a consumer's retry delay.
func TestRabbitMQBroker_Close_doesNotWaitForConsumerRetry(t *testing.T) {
	q := testQueue(t) // never declared: the consumer keeps retrying
	b := newConsumer(t, q, 30*time.Second)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, b.consumerChannelsOpened.Load(), int64(1))
	}, 5*time.Second, 20*time.Millisecond, "consumer did not start")
	time.Sleep(100 * time.Millisecond) // let it fail and start waiting

	start := time.Now()
	b.Close(context.Background())

	assert.Less(t, time.Since(start), time.Second, "Close waited for the retry delay")
}
