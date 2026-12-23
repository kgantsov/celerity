package celery

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/task"
)

func newV2(t *testing.T) Protocol {
	t.Helper()
	p, err := NewProtocol(slog.Default(), "2.0")
	require.NoError(t, err)
	return p
}

func TestV2_ToRawMessage_headers(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{
		ID:            "task-1",
		Task:          "tasks.add",
		QueueName:     "jobs",
		Args:          []any{5, 3},
		Kwargs:        map[string]any{"force": true},
		CorrelationId: "task-1",
		RetryCount:    2,
	})
	require.NoError(t, err)

	host, err := os.Hostname()
	require.NoError(t, err)

	assert.Equal(t, map[string]any{
		"lang":          "py",
		"task":          "tasks.add",
		"id":            "task-1",
		"shadow":        nil,
		"eta":           nil,
		"expires":       nil,
		"group":         nil,
		"group_index":   nil,
		"retries":       2,
		"timelimit":     []any{nil, nil},
		"root_id":       "task-1",
		"parent_id":     nil,
		"argsrepr":      "[5,3]",
		"kwargsrepr":    `{"force":true}`,
		"origin":        fmt.Sprintf("gen%d@%s", os.Getpid(), host),
		"ignore_result": false,
	}, msg.Headers)
	assert.Equal(t, "jobs", msg.Queue)
	assert.Equal(t, "application/json", msg.ContentType)
	assert.Equal(t, "utf-8", msg.ContentEncoding)
	assert.Equal(t, "task-1", msg.CorrelationID)
	assert.JSONEq(t,
		`[[5,3],{"force":true},{"callbacks":null,"errbacks":null,"chain":null,"chord":null}]`,
		string(msg.Body),
	)
}

func TestV2_ToRawMessage_emptyArgs(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{ID: "id", Task: "tasks.ping"})
	require.NoError(t, err)

	assert.Equal(t, "[]", msg.Headers["argsrepr"])
	assert.Equal(t, "{}", msg.Headers["kwargsrepr"])
	assert.JSONEq(t,
		`[[],{},{"callbacks":null,"errbacks":null,"chain":null,"chord":null}]`,
		string(msg.Body),
	)
}

func TestV2_ToRawMessage_truncatesRepr(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{
		ID:   "id",
		Task: "tasks.big",
		Args: []any{strings.Repeat("ж", 2000)},
	})
	require.NoError(t, err)

	require.IsType(t, "", msg.Headers["argsrepr"])
	repr := msg.Headers["argsrepr"].(string)
	assert.Len(t, []rune(repr), reprMaxSize)
	assert.True(t, strings.HasSuffix(repr, "..."))
}

func TestV2_ToTask_retriesAnyIntType(t *testing.T) {
	tests := []struct {
		name    string
		retries any
		want    int8
	}{
		{"int8 from celerity v0.2", int8(3), 3},
		{"int32 from Python Celery", int32(4), 4},
		{"int64", int64(5), 5},
		{"int", 6, 6},
		{"clamped above int8", int64(1000), math.MaxInt8},
		{"missing", nil, 0},
		{"wrong type", "7", 0},
	}
	p := newV2(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := map[string]any{"id": "id", "task": "tasks.add"}
			if tt.retries != nil {
				headers["retries"] = tt.retries
			}
			tk, err := p.ToTask(&broker.RawMessage{
				Headers: headers,
				Body:    []byte(`[[],{},{}]`),
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, tk.RetryCount)
		})
	}
}

func TestV2_ToTask_roundTrip(t *testing.T) {
	p := newV2(t)
	in := &task.Task{
		ID:            "id-1",
		Task:          "tasks.add",
		QueueName:     "celery",
		Args:          []any{1.0, "two"},
		Kwargs:        map[string]any{"three": 3.0},
		ReplyTo:       "reply-q",
		CorrelationId: "id-1",
		RetryCount:    1,
	}

	msg, err := p.ToRawMessage(in)
	require.NoError(t, err)

	// Headers travel as AMQP field values: retries comes back as int32.
	require.IsType(t, 0, msg.Headers["retries"])
	msg.Headers["retries"] = int32(msg.Headers["retries"].(int))

	out, err := p.ToTask(msg)
	require.NoError(t, err)

	assert.Equal(t, in.ID, out.ID)
	assert.Equal(t, in.Task, out.Task)
	assert.Equal(t, in.QueueName, out.QueueName)
	assert.Equal(t, in.Args, out.Args)
	assert.Equal(t, in.Kwargs, out.Kwargs)
	assert.Equal(t, in.ReplyTo, out.ReplyTo)
	assert.Equal(t, in.CorrelationId, out.CorrelationId)
	assert.Equal(t, in.RetryCount, out.RetryCount)

	var body []json.RawMessage
	require.NoError(t, json.Unmarshal(msg.Body, &body))
	assert.Len(t, body, 3)
}

func TestV2_ToRawMessage_retryKeepsHeaders(t *testing.T) {
	p := newV2(t)

	// A group member as Python Celery would send it (header values typed as
	// amqp091 decodes them), then republished for a retry.
	tk, err := p.ToTask(&broker.RawMessage{
		Queue: "jobs",
		Headers: map[string]any{
			"lang":          "other",
			"id":            "child",
			"task":          "tasks.add",
			"root_id":       "root",
			"parent_id":     "parent",
			"group":         "group-1",
			"group_index":   int32(2),
			"shadow":        "renamed",
			"expires":       "2026-12-31T00:00:00+00:00",
			"timelimit":     []any{int32(30), int32(25)},
			"ignore_result": true,
			"eta":           "2026-12-22T10:00:00+00:00",
			"retries":       int32(0),
			"argsrepr":      "(1, 2)",
			"kwargsrepr":    "{'stale': 1}",
			"origin":        "gen1@python-host",
			"x-custom":      "kept",
			// Set by RabbitMQ on delivery, not to be republished.
			"x-death":             []any{amqp.Table{"count": int64(1), "queue": "jobs"}},
			"x-first-death-queue": "jobs",
			"x-last-death-reason": "rejected",
			"x-delivery-count":    int64(1),
		},
		Body: []byte(`[[1,2],{},{}]`),
	})
	require.NoError(t, err)

	tk.RetryCount++
	// Changed after parsing, to tell regenerated headers from kept ones.
	tk.ID, tk.Task = "child-retry", "tasks.add_v2"
	msg, err := p.ToRawMessage(tk)
	require.NoError(t, err)

	// Kept as they arrived.
	assert.Equal(t, "root", msg.Headers["root_id"])
	assert.Equal(t, "parent", msg.Headers["parent_id"])
	assert.Equal(t, "group-1", msg.Headers["group"])
	assert.Equal(t, int32(2), msg.Headers["group_index"])
	assert.Equal(t, "renamed", msg.Headers["shadow"])
	assert.Equal(t, "2026-12-31T00:00:00+00:00", msg.Headers["expires"])
	assert.Equal(t, []any{int32(30), int32(25)}, msg.Headers["timelimit"])
	assert.Equal(t, true, msg.Headers["ignore_result"])
	assert.Equal(t, "kept", msg.Headers["x-custom"])
	// Written afresh for this publish.
	assert.Equal(t, 1, msg.Headers["retries"])
	assert.Nil(t, msg.Headers["eta"])
	assert.Equal(t, "[1,2]", msg.Headers["argsrepr"])
	assert.Equal(t, "{}", msg.Headers["kwargsrepr"])
	assert.Equal(t, origin(), msg.Headers["origin"])
	assert.Equal(t, "child-retry", msg.Headers["id"])
	assert.Equal(t, "tasks.add_v2", msg.Headers["task"])
	assert.Equal(t, "py", msg.Headers["lang"])
	// Dropped.
	for _, k := range []string{"x-death", "x-first-death-queue", "x-last-death-reason", "x-delivery-count"} {
		assert.NotContains(t, msg.Headers, k)
	}
}

func TestV2_ToRawMessage_emptyRootIDIsReplaced(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{ID: "id", Headers: map[string]any{"root_id": ""}})
	require.NoError(t, err)

	assert.Equal(t, "id", msg.Headers["root_id"])
}

func TestIsCeleryHeader_coversEveryHeaderToRawMessageWrites(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{ID: "id", Task: "tasks.ping"})
	require.NoError(t, err)

	for k := range msg.Headers {
		assert.True(t, IsCeleryHeader(k), k)
	}
	assert.False(t, IsCeleryHeader("__metadata__"))
}

func TestV2_ToRawMessage_newTaskIsItsOwnRoot(t *testing.T) {
	p := newV2(t)

	msg, err := p.ToRawMessage(&task.Task{ID: "id", Task: "tasks.ping"})
	require.NoError(t, err)

	assert.Equal(t, "id", msg.Headers["root_id"])
	assert.Nil(t, msg.Headers["parent_id"])
}
