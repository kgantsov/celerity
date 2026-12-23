// Package taskctx carries the details of the task a handler is running in its
// context.Context, from the worker to the handler and on to the client when
// the handler publishes another task.
package taskctx

import (
	"context"
	"maps"
)

// Info describes a running task. Headers holds every header of the message
// the task arrived in, Celery's own and custom ones alike, with values as
// the AMQP library decoded them: a Python dict arrives as amqp.Table
// (map[string]any), a list as []any, an int as int8 to int64, and so on.
type Info struct {
	ID       string
	Name     string
	Queue    string
	Retries  int
	RootID   string
	ParentID string
	Headers  map[string]any
}

type key struct{}

// With returns ctx carrying info.
func With(ctx context.Context, info Info) context.Context {
	return context.WithValue(ctx, key{}, info)
}

// From returns the task info in ctx and whether there is one: false outside
// a task handler. Headers is a copy, so a caller may change it without
// changing what the worker republishes on a retry.
func From(ctx context.Context) (Info, bool) {
	info, ok := ctx.Value(key{}).(Info)
	if ok {
		info.Headers = maps.Clone(info.Headers)
	}
	return info, ok
}
