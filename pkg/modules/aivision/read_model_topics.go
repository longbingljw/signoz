package aivision

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/SigNoz/signoz/pkg/errors"
	"github.com/SigNoz/signoz/pkg/ingest"
)

// Stable v1 layout. Operation bits are independent of file direction.
// The first file block represents either direction, followed by input and output.
var operationTopics = []string{"conversation", "mcp", "skill", "memory"}
var fileTopics = []string{"image", "audio", "video", "pdf", "markdown", "html", "powerpoint"}

func topicBit(topic, direction string) int64 {
	if i := slices.Index(operationTopics, topic); i >= 0 {
		return 1 << i
	}
	i := slices.Index(fileTopics, topic)
	if i < 0 {
		return 0
	}
	switch direction {
	case "input":
		i += len(fileTopics)
	case "output":
		i += 2 * len(fileTopics)
	}
	return 1 << (len(operationTopics) + i)
}

// A negative mask records an explicit decline. A missing index is legacy data
// for incremental backfill. A zero mask proves the absence of matches.
func validateTopicIndex(value any) error {
	index, ok := value.(map[string]any)
	invalid := errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid Trace topic index")
	if !ok {
		return invalid
	}
	if raw, present := index["models"]; present {
		models, ok := raw.([]any)
		if !ok || len(models) > 128 || len(index) != 3 {
			return invalid
		}
		for _, v := range models {
			name, ok := v.(string)
			if !ok || name == "" || len(name) > 255 {
				return invalid
			}
		}
	} else if len(index) != 2 {
		return invalid
	}
	number, ok := index["mask"].(json.Number)
	mask, err := number.Int64()
	if !ok || err != nil {
		return invalid
	}
	sources, ok := index["sources"].([]any)
	if !ok {
		return invalid
	}
	return validateTopicSources(sources, mask)
}

func decodeObservationModels(raw string) ([]string, bool) {
	var names []string
	if len(raw) > traceListPreparedRowLimit || json.Unmarshal([]byte(raw), &names) != nil || names == nil || len(names) > 128 {
		return nil, false
	}
	for _, v := range names {
		if v == "" || len(v) > 255 {
			return nil, false
		}
	}
	return names, true
}

func validateTopicSources(sources []any, mask int64) error {
	invalid := errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid Trace topic sources")
	if sources == nil || len(sources) > len(operationTopics)+2*len(fileTopics) {
		return invalid
	}
	if mask == -1 && len(sources) == 0 {
		return nil
	}
	var observed int64
	for _, entry := range sources {
		if !validTraceListSources([]any{entry}) {
			return invalid
		}
		source := entry.(map[string]any)
		topic := source["topic"].(string)
		direction, _ := source["direction"].(string)
		bit := topicBit(topic, direction)
		if bit == 0 || observed&bit != 0 {
			return invalid
		}
		observed |= bit | topicBit(topic, "any")
	}
	if mask != observed {
		return invalid
	}
	return nil
}

type topicFilter struct {
	wire      string
	names     []string
	direction string
	all       bool
	mask      int64
}

func parseTopicFilter(wire string) (*topicFilter, error) {
	parts := strings.SplitN(wire, ":", 3)
	invalid := errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid topic_filter_v1")
	if len(parts) != 3 || len(wire) > 160 || (parts[0] != "any" && parts[0] != "all") ||
		(parts[1] != "any" && parts[1] != "input" && parts[1] != "output") {
		return nil, invalid
	}
	f := &topicFilter{wire: wire, all: parts[0] == "all", direction: parts[1], names: strings.Split(parts[2], ",")}
	for _, name := range f.names {
		bit := topicBit(name, f.direction)
		if bit == 0 || f.mask&bit != 0 {
			return nil, invalid
		}
		f.mask |= bit
	}
	return f, nil
}

func (f *topicFilter) predicate() (string, []any) {
	expr := "(p." + ingest.TraceProjectionTopicsMaskColumn + " & ?)"
	if f.all {
		return expr + "=?", []any{f.mask, f.mask}
	}
	return expr + "<>0", []any{f.mask}
}

func decodeTopicSources(raw any, mask int64) ([]any, bool) {
	text, ok := raw.(string)
	if !ok || mask < 0 || len(text) > traceListPreparedRowLimit {
		return nil, false
	}
	var entries []any
	if json.Unmarshal([]byte(text), &entries) != nil || validateTopicSources(entries, mask) != nil {
		return nil, false
	}
	return entries, true
}

// Preserve canonical Span traversal order for undirected searches. Return
// exactly one locator per requested match, never unrelated media sources.
func (f *topicFilter) matchedSources(raw any, mask int64) ([]any, bool) {
	entries, ok := decodeTopicSources(raw, mask)
	if !ok {
		return nil, false
	}
	matches := make([]any, 0, len(f.names))
	for _, name := range f.names {
		if mask&topicBit(name, f.direction) == 0 {
			continue
		}
		before := len(matches)
		for _, entry := range entries {
			source, _ := entry.(map[string]any)
			if source["topic"] == name && (source["direction"] == nil || f.direction == "any" || source["direction"] == f.direction) {
				matches = append(matches, entry)
				break
			}
		}
		if len(matches) == before {
			return nil, false
		}
	}
	return matches, (!f.all || len(matches) == len(f.names)) && validTraceListSources(matches)
}
