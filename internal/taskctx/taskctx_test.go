package taskctx

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFrom_outsideATask(t *testing.T) {
	_, ok := From(context.Background())

	assert.False(t, ok)
}

func TestFrom_returnsWhatWithStored(t *testing.T) {
	want := Info{
		ID: "id", Name: "tasks.add", Queue: "jobs", Retries: 2,
		RootID: "root", ParentID: "parent",
		Headers: map[string]any{"__metadata__": map[string]any{"request_id": "r1"}},
	}

	got, ok := From(With(context.Background(), want))

	require.True(t, ok)
	assert.Equal(t, want, got)
}

func TestFrom_headersAreACopy(t *testing.T) {
	headers := map[string]any{"x-custom": "kept"}
	ctx := With(context.Background(), Info{Headers: headers})

	got, _ := From(ctx)
	got.Headers["x-custom"] = "changed"
	got.Headers["x-new"] = "added"

	assert.Equal(t, map[string]any{"x-custom": "kept"}, headers)
}
