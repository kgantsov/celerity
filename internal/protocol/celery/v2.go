package celery

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/kgantsov/celerity/internal/broker"
	"github.com/kgantsov/celerity/internal/task"
)

type CeleryPtotocolV2 struct {
	logger *slog.Logger
}

// CeleryV2Payload represents the body array: [args, kwargs, embed]
type CeleryV2Payload struct {
	Args   []any          `json:"0"`
	Kwargs map[string]any `json:"1"`
}

// MarshalJSON always emits the canonical Celery array format: [[args], {kwargs}, {embed}].
func (p CeleryV2Payload) MarshalJSON() ([]byte, error) {
	args := p.Args
	if args == nil {
		args = []any{}
	}
	kwargs := p.Kwargs
	if kwargs == nil {
		kwargs = map[string]any{}
	}
	embed := map[string]any{"callbacks": nil, "errbacks": nil, "chain": nil, "chord": nil}
	return json.Marshal([]any{args, kwargs, embed})
}

// UnmarshalJSON handles decoding the top-level JSON array format
func (p *CeleryV2Payload) UnmarshalJSON(data []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw[0], &p.Args); err != nil {
			return err
		}
	}
	if len(raw) > 1 {
		if err := json.Unmarshal(raw[1], &p.Kwargs); err != nil {
			return err
		}
	}
	return nil
}

type Reply struct {
	TaskID    string        `json:"task_id"`
	Status    string        `json:"status"`
	Result    any           `json:"result"`
	Traceback interface{}   `json:"traceback"`
	Children  []interface{} `json:"children"`
}

// ParseCeleryDelivery parses an AMQP delivery into a Task struct
func (p *CeleryPtotocolV2) ToTask(msg *broker.RawMessage) (*task.Task, error) {
	task := &task.Task{
		QueueName:     msg.Queue,
		Delivery:      msg.Delivery,
		ReplyTo:       msg.ReplyTo,
		CorrelationId: msg.CorrelationID,
	}

	if id, ok := msg.Headers["id"].(string); ok {
		task.ID = id
	}
	if taskName, ok := msg.Headers["task"].(string); ok {
		task.Task = taskName
	}
	task.Headers = msg.Headers

	// The retry count arrives as whatever integer type the producer chose:
	// int32 or int64 from Python Celery, int8 from older celerity versions.
	if retryCount, ok := toInt8(msg.Headers["retries"]); ok {
		task.RetryCount = retryCount
	}

	var payload CeleryV2Payload
	if err := json.Unmarshal(msg.Body, &payload); err != nil {
		return nil, fmt.Errorf("failed to decode v1 payload: %w", err)
	}

	task.Args = payload.Args
	task.Kwargs = payload.Kwargs

	return task, nil
}

func (p *CeleryPtotocolV2) ToRawMessage(tk *task.Task) (*broker.RawMessage, error) {
	payload := CeleryV2Payload{
		Args:   tk.Args,
		Kwargs: tk.Kwargs,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to encode v2 payload: %w", err)
	}

	// The same header set Python Celery's AMQP.as_task_v2 sends, so Python
	// workers (and tools such as Flower) see a regular Celery message.
	headers := map[string]any{
		"lang":          "py",
		"task":          tk.Task,
		"id":            tk.ID,
		"shadow":        nil,
		"eta":           nil,
		"expires":       nil,
		"group":         nil,
		"group_index":   nil,
		"retries":       int(tk.RetryCount),
		"timelimit":     []any{nil, nil},
		"root_id":       tk.ID,
		"parent_id":     nil,
		"argsrepr":      argsRepr(payload.Args, "[]"),
		"kwargsrepr":    argsRepr(payload.Kwargs, "{}"),
		"origin":        origin(),
		"ignore_result": false,
	}
	// A retried task keeps the headers it arrived with, as Celery's
	// Task.retry does: its lineage (root_id, parent_id), group, time limits,
	// expiry and any custom headers. Only what describes this publish is
	// written afresh, and what RabbitMQ itself added on delivery is dropped.
	for k, v := range tk.Headers {
		if _, fresh := freshHeaders[k]; !fresh && !brokerSet(k) {
			headers[k] = v
		}
	}
	if rootID, _ := headers["root_id"].(string); rootID == "" {
		headers["root_id"] = tk.ID
	}

	return &broker.RawMessage{
		Queue:           tk.QueueName,
		Body:            body,
		Headers:         headers,
		ContentType:     "application/json",
		ContentEncoding: "utf-8",
		ReplyTo:         tk.ReplyTo,
		CorrelationID:   tk.CorrelationId,
	}, nil
}

// freshHeaders are written anew on every publish, even when retrying a task
// that arrived with them. eta is among them because a retry is republished
// for immediate delivery.
var freshHeaders = map[string]struct{}{
	"lang": {}, "task": {}, "id": {}, "retries": {}, "eta": {},
	"argsrepr": {}, "kwargsrepr": {}, "origin": {},
}

// IsCeleryHeader reports whether k is one of the headers Celery's protocol
// defines, which ToRawMessage writes itself, as opposed to a custom header.
func IsCeleryHeader(k string) bool {
	_, ok := celeryHeaders[k]
	return ok
}

// celeryHeaders are the headers ToRawMessage writes, as Python Celery's
// AMQP.as_task_v2 does.
var celeryHeaders = map[string]struct{}{
	"lang": {}, "task": {}, "id": {}, "shadow": {}, "eta": {}, "expires": {},
	"group": {}, "group_index": {}, "retries": {}, "timelimit": {},
	"root_id": {}, "parent_id": {}, "argsrepr": {}, "kwargsrepr": {},
	"origin": {}, "ignore_result": {},
}

// brokerSet reports whether RabbitMQ sets header k on the messages it
// delivers: dead-lettering history and the quorum queue delivery count. They
// describe the delivery that arrived, not the republished message.
func brokerSet(k string) bool {
	return k == "x-death" || k == "x-delivery-count" ||
		strings.HasPrefix(k, "x-first-death-") || strings.HasPrefix(k, "x-last-death-")
}

// reprMaxSize matches Celery's default argsrepr_maxsize/kwargsrepr_maxsize.
const reprMaxSize = 1024

// argsRepr renders v for the argsrepr/kwargsrepr headers. They are only
// informational (logs, Flower), so JSON stands in for Python's saferepr. A
// nil slice or map renders as empty.
func argsRepr[T []any | map[string]any](v T, empty string) string {
	if len(v) == 0 {
		return empty
	}
	b, err := json.Marshal(v)
	if err != nil {
		return empty
	}
	if len(b) <= reprMaxSize { // at most reprMaxSize runes, too
		return string(b)
	}
	// A rune is at most 4 bytes, so this prefix holds the first reprMaxSize
	// runes; converting only it keeps large args from being copied whole.
	r := []rune(string(b[:min(len(b), 4*reprMaxSize)]))
	if len(r) > reprMaxSize {
		return string(r[:reprMaxSize-3]) + "..."
	}
	return string(r)
}

// origin identifies the producer as "gen<pid>@<hostname>", as Celery's
// anon_nodename does.
var origin = sync.OnceValue(func() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("gen%d@%s", os.Getpid(), host)
})

// toInt8 converts an integer header value of any width to int8, clamping
// values outside the int8 range.
func toInt8(v any) (int8, bool) {
	var n int64
	switch x := v.(type) {
	case int8:
		return x, true
	case int16:
		n = int64(x)
	case int32:
		n = int64(x)
	case int64:
		n = x
	case int:
		n = int64(x)
	case uint8:
		n = int64(x)
	case uint16:
		n = int64(x)
	case uint32:
		n = int64(x)
	default:
		return 0, false
	}
	return int8(max(math.MinInt8, min(math.MaxInt8, n))), true
}

func (p *CeleryPtotocolV2) BuildReplyMessage(
	tk *task.Task, status string, result any,
) (*broker.RawMessage, error) {
	if s, ok := result.([]any); ok && len(s) == 1 {
		result = s[0]
	}
	reply := Reply{
		TaskID:    tk.CorrelationId,
		Status:    status,
		Result:    result,
		Traceback: nil,
		Children:  []interface{}{},
	}
	resultBytes, err := json.Marshal(reply)

	if err != nil {
		return nil, err
	}

	return &broker.RawMessage{
		Queue: tk.ReplyTo,
		Body:  resultBytes,
	}, nil
}
