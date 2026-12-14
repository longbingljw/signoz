package aivision

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopicFilterProofAndOrdering(t *testing.T) {
	output := map[string]any{"topic": "pdf", "spanId": "ab", "direction": "output", "spanStartNs": "1700000000000000017", "sourceRevision": "81"}
	input := map[string]any{"topic": "pdf", "spanId": "bc", "direction": "input", "spanStartNs": "1700000000000000018", "sourceRevision": "83"}
	mcp := map[string]any{"topic": "mcp", "spanId": "ab", "spanStartNs": "1700000000000000017", "sourceRevision": "81"}
	sources := []any{output, mcp, input}
	// Orthogonal bits for operation, either file, input file and output file.
	const mask = 1<<1 | 1<<7 | 1<<14 | 1<<21
	data, err := json.Marshal(sources)
	require.NoError(t, err)
	require.NoError(t, validateTopicSources(sources, mask))
	require.NoError(t, validateTopicSources([]any{}, -1))
	require.NoError(t, validateTopicSources([]any{}, 0))
	require.Error(t, validateTopicSources(nil, 0))
	require.Error(t, validateTopicSources(sources, mask-2))
	require.Error(t, validateTopicSources(append(sources, input), mask))
	for _, tc := range []struct {
		wire string
		want []any
	}{
		{"all:any:pdf,mcp", []any{output, mcp}}, {"any:input:pdf,image", []any{input}},
		{"all:output:mcp,pdf", []any{mcp, output}}, {"any:input:mcp", []any{mcp}},
	} {
		filter, err := parseTopicFilter(tc.wire)
		require.NoError(t, err)
		got, ok := filter.matchedSources(string(data), mask)
		require.True(t, ok)
		require.Equal(t, tc.want, got)
		window, filtered := readModelWindowParams(nativeListParams{Topics: filter})
		require.True(t, filtered)
		require.Nil(t, window.Topics)
		_, ok = filter.matchedSources("[]", mask)
		require.False(t, ok)
	}
	for _, wire := range []string{"any:any:pdf,pdf", "all:other:pdf", "bad:any:audio", "all:any:", "all:any:video,%", "all:any:internal"} {
		_, err := parseTopicFilter(wire)
		require.Error(t, err)
	}
	output["url"] = "private"
	require.Error(t, validateTopicSources(sources, mask))
}

func TestTopicIndexRequiresMatchingMaskAndTypedWitnesses(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`{"mask":0,"sources":[]}`, true},
		{`{"mask":-1,"sources":[]}`, true},
		{`{"mask":0.3,"sources":[]}`, false},
		{`{"mask":2,"sources":[]}`, false},
		{`{"mask":-2,"sources":[]}`, false},
		{`{"mask":0,"sources":null}`, false},
		{`{"mask":0,"sources":[],"extra":"private"}`, false},
	} {
		p := validProjection()
		row, err := tracePageJSON(string(p.Row))
		require.NoError(t, err)
		row["_contentIndexV1"] = json.RawMessage(tc.raw)
		p.Row, err = json.Marshal(row)
		require.NoError(t, err)
		require.Equal(t, tc.valid, validateTraceProjection(p) == nil, tc.raw)
	}
}

func TestTopicIndexModelProofBounds(t *testing.T) {
	index := map[string]any{"mask": json.Number("0"), "sources": []any{}}
	require.NoError(t, validateTopicIndex(index))
	for _, v := range []any{[]any{}, []any{"child", "模型"}} {
		index["models"] = v
		require.NoError(t, validateTopicIndex(index))
	}
	for _, v := range []any{nil, true, []any{1}, []any{""}, []any{strings.Repeat("界", 86)}, make([]any, 129)} {
		index["models"] = v
		require.Error(t, validateTopicIndex(index))
	}
}

func TestObservationModelsMatchSingleSpan(t *testing.T) {
	for _, raw := range []string{"", "null", "[null]", "[1]", "true", "{}"} {
		_, ok := decodeObservationModels(raw)
		require.False(t, ok, raw)
	}
	_, ok := decodeObservationModels("[]")
	require.True(t, ok)
	p := validProjection()
	p.Model = "root"
	var row map[string]any
	require.NoError(t, json.Unmarshal(p.Row, &row))
	for _, models := range [][]string{{}, {"child"}, {"root", "child"}, {"root"}} {
		row["_contentIndexV1"] = map[string]any{"mask": 0, "sources": []any{}, "models": models}
		p.Row, _ = json.Marshal(row)
		if len(models) == 1 && models[0] == "root" {
			require.NoError(t, validateTraceProjection(p))
		} else {
			require.Error(t, validateTraceProjection(p))
		}
	}
}
