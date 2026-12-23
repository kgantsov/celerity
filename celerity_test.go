package celerity

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kgantsov/celerity/internal/broker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestNewCelerity_defaults(t *testing.T) {
	c := NewCelerity("amqp://guest:guest@localhost", []string{"default"})
	assert.Equal(t, 5, c.config.Worker.Count)
	assert.Equal(t, 5, c.config.Broker.PrefetchCount)
	assert.Equal(t, []string{"default"}, c.config.Broker.Queues)
}

func TestNewCelerity_options(t *testing.T) {
	tests := []struct {
		name                  string
		opts                  []Option
		wantWorkers           int
		wantPrefetchCount     int
		wantPublisherConfirms bool
	}{
		{
			name:              "default values",
			opts:              nil,
			wantWorkers:       5,
			wantPrefetchCount: 5,
		},
		{
			name:              "custom workers",
			opts:              []Option{WithWorkers(10)},
			wantWorkers:       10,
			wantPrefetchCount: 5,
		},
		{
			name:              "custom prefetch",
			opts:              []Option{WithPrefetchCount(2)},
			wantWorkers:       5,
			wantPrefetchCount: 2,
		},
		{
			name:              "both options",
			opts:              []Option{WithWorkers(3), WithPrefetchCount(1)},
			wantWorkers:       3,
			wantPrefetchCount: 1,
		},
		{
			name:                  "publisher confirms",
			opts:                  []Option{WithPublisherConfirms(true)},
			wantWorkers:           5,
			wantPrefetchCount:     5,
			wantPublisherConfirms: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewCelerity("amqp://localhost", []string{"q"}, tt.opts...)
			assert.Equal(t, tt.wantWorkers, c.config.Worker.Count)
			assert.Equal(t, tt.wantPrefetchCount, c.config.Broker.PrefetchCount)
			assert.Equal(t, tt.wantPublisherConfirms, c.config.Broker.PublisherConfirms)
		})
	}
}

func TestRegisterTask(t *testing.T) {
	tests := []struct {
		name       string
		taskName   string
		fn         any
		paramNames []string
		wantErr    bool
	}{
		{
			name:       "valid function",
			taskName:   "add",
			fn:         func(a, b int) (int, error) { return a + b, nil },
			paramNames: []string{"a", "b"},
		},
		{
			name:       "not a function",
			taskName:   "bad",
			fn:         42,
			paramNames: []string{},
			wantErr:    true,
		},
		{
			name:       "param count mismatch",
			taskName:   "mismatch",
			fn:         func(a int) error { return nil },
			paramNames: []string{"a", "b"},
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewCelerity("amqp://localhost", []string{"q"})
			err := c.RegisterTask(tt.taskName, tt.fn, tt.paramNames)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

type mockDelivery struct {
	mock.Mock
}

func (m *mockDelivery) Ack(multiple bool) error {
	return m.Called(multiple).Error(0)
}

func (m *mockDelivery) Nack(multiple bool) error {
	return m.Called(multiple).Error(0)
}

func (m *mockDelivery) Reject() error {
	return m.Called().Error(0)
}

func (m *mockDelivery) SetAcksLate(acksLate bool) {
	m.Called(acksLate)
}

func TestCelerity_StartStop(t *testing.T) {
	acked := make(chan struct{})
	delivery := &mockDelivery{}
	delivery.On("Ack", false).Return(nil).Run(func(args mock.Arguments) {
		select {
		case acked <- struct{}{}:
		default:
		}
	})

	body, err := json.Marshal([]any{[]any{float64(1), float64(2)}, map[string]any{}, nil})
	require.NoError(t, err)
	msg := &broker.RawMessage{
		Headers:  map[string]any{"id": "test-id", "task": "add", "retries": int8(0)},
		Body:     body,
		Delivery: delivery,
	}

	b := &broker.MockBroker{}
	b.On("Start").Return()
	b.On("Close", mock.Anything).Return()
	b.On("GetMessage", mock.Anything).Once().Return(msg, nil)
	b.On("GetMessage", mock.Anything).Return((*broker.RawMessage)(nil), context.Canceled)

	c := NewCelerity("amqp://localhost", []string{"q"}, WithWorkers(2))
	c.broker = b
	require.NoError(
		t,
		c.RegisterTask(
			"add", func(a, b int) (int, error) { return a + b, nil }, []string{"a", "b"},
		),
	)

	ctx, cancel := context.WithCancel(context.Background())
	c.Start(ctx)

	select {
	case <-acked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for task ack")
	}

	cancel()
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	c.Stop(stopCtx)

	b.AssertCalled(t, "Start")
	b.AssertCalled(t, "Close", mock.Anything)
}

func TestCelerity_BrokerError(t *testing.T) {
	broker := &broker.MockBroker{}
	broker.On("Start").Return()
	broker.On("Close", mock.Anything).Return()
	broker.On("GetMessage", mock.Anything).Return(nil, errors.New("connection lost"))

	c := NewCelerity("amqp://localhost", []string{"q"})
	c.broker = broker

	ctx, cancel := context.WithCancel(context.Background())
	c.Start(ctx)

	// broker error should cause the processing loop to exit cleanly
	time.Sleep(50 * time.Millisecond)
	cancel()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	c.Stop(stopCtx)

	broker.AssertCalled(t, "Start")
}
