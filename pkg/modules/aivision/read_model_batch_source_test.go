package aivision

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestProjectionSourceBatchSizeMatchesCompleteEncoding(t *testing.T) {
	source := func(spans ...map[string]any) *batchTraceSource {
		t.Helper()
		n := int64(len(spans))
		item := &batchTraceSource{revision: 1, min: 100, max: 300, user: "Alice <&> \"用户\"", product: "🧭", count: n, seen: n, spans: spans}
		for _, span := range spans {
			size, err := encodedSpanBytes(span)
			require.NoError(t, err)
			item.wireBytes += size
		}
		return item
	}
	multi := source(
		map[string]any{"span_id": "a", "tags": []any{nil, false, 3.25, int64(-5), json.Number("9007199254740993")}},
		map[string]any{"span_id": "b", "events": []any{map[string]any{"<key>": "\n\t\x00\\\"输入<&>\u2028\u2029"}}},
		map[string]any{"span_id": "c", "body": "🧭\xff", "attrs": map[string]any{}},
	)
	single := source(map[string]any{"span_id": "d", "message": ""})
	partial := source(map[string]any{"span_id": "e"})
	partial.count++
	sources := map[string]*batchTraceSource{
		"aaa": multi, "bbb": single, "ccc": partial, "ddd": {reason: "source_json_invalid"},
	}
	for _, ids := range [][]string{{"aaa"}, {"bbb"}, {"ccc", "ddd", "eee"}, {"eee", "aaa", "ccc", "bbb", "ddd"}} {
		result, size, err := batchTraceSourceResult(ids, sources, 7)
		require.NoError(t, err)
		whole, err := encodedSpanBytes(result)
		require.NoError(t, err)
		require.Equal(t, whole, size)
		data := result["data"].([]any)
		for i, id := range ids {
			item := data[i].(map[string]any)
			require.Equal(t, id, item["trace_id"])
			if id == "aaa" || id == "bbb" {
				require.Equal(t, sources[id].spans, item["spans"])
			} else {
				require.NotContains(t, item, "spans")
			}
		}
	}
}

func TestProjectionSourceBatchExactWireLimit(t *testing.T) {
	read := func(message string, accepted bool) map[string]any {
		t.Helper()
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		store := &oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
		mock.ExpectBegin()
		expectProjectionMaintenance(mock, true, false)
		// Escaped scope exceeds the streaming reserve, so the final envelope
		// check (not the raw or per-row check) decides the boundary.
		mock.ExpectQuery("SELECT trace_id,source_revision").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "source_revision", "min_timestamp", "max_timestamp", "user_id", "agent_product", "scope_valid"}).AddRow("abc", 1, 100, 200, strings.Repeat("&", 255), "app", true))
		raw := len(message) + 8192
		mock.ExpectQuery("SELECT trace_id,COUNT").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "span_count", "source_bytes", "maximum_span_bytes"}).AddRow("abc", 1, raw, raw))
		mock.ExpectQuery("SELECT trace_id,").WillReturnRows(sqlmock.NewRows([]string{"trace_id", "span_id", "status_message"}).AddRow("abc", "a", message))
		if accepted {
			mock.ExpectCommit()
		} else {
			mock.ExpectRollback()
		}
		result, err := store.traceSourceBatch(context.Background(), "org", "space", []string{"abc"})
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		return result.(map[string]any)
	}
	empty, err := encodedSpanBytes(read("", true))
	require.NoError(t, err)
	remaining := projectionBatchPayloadLimit - empty
	// encoding/json emits six bytes per escaped ampersand.
	message := strings.Repeat("&", remaining/6) + strings.Repeat("a", remaining%6)
	exact, err := encodedSpanBytes(read(message, true))
	require.NoError(t, err)
	require.Equal(t, projectionBatchPayloadLimit, exact)
	require.Equal(t, readModelUnsupported("source_batch_payload_limit"), read(message+"x", false))
}
