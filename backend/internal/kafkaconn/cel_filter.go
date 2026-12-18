package kafkaconn

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/ext"
	"github.com/twmb/franz-go/pkg/kgo"
)

// CEL smart filters (kafbat MessageFilters.celScriptFilter). A script sees one
// variable, `record`, with the same fields as kafbat:
//
//	partition, offset, timestampMs  int
//	keyAsText, valueAsText          string (absent when the key/value is null)
//	key, value                      parsed JSON when the text is JSON, else the text
//	headers                         map(string, string)
//
// so kafbat scripts such as `record.value.status == "FAILED"` or
// `has(record.key) && record.keyAsText.startsWith("eu-")` work unchanged.
// The strings and encoders extensions match kafbat's compiler libraries.

// celFilterCostLimit bounds one evaluation so a pathological script (deep
// comprehensions over a large value) cannot stall a scan.
const celFilterCostLimit = 1_000_000

// celFilterMaxScript bounds the script text accepted from callers.
const celFilterMaxScript = 8 << 10

var celEnvironment = sync.OnceValues(func() (*cel.Env, error) {
	return cel.NewEnv(
		cel.Variable("record", cel.MapType(cel.StringType, cel.DynType)),
		ext.Strings(),
		ext.Encoders(),
	)
})

// celFilter is a compiled, reusable smart filter (safe for concurrent use).
type celFilter struct {
	program cel.Program
}

// celRecord is the input of one evaluation.
type celRecord struct {
	Partition   int32
	Offset      int64
	TimestampMs int64
	Key         []byte
	Value       []byte // decoded value text (after codec / schema decoding)
	Headers     map[string]string
}

// compileCelFilter parses and type-checks script; compile errors are
// parameter errors (-32602) carrying CEL's own message.
func compileCelFilter(script string) (*celFilter, error) {
	script = strings.TrimSpace(script)
	if script == "" {
		return nil, nil
	}
	if len(script) > celFilterMaxScript {
		return nil, &InvalidParamsError{Msg: fmt.Sprintf("celFilter exceeds %d bytes", celFilterMaxScript)}
	}
	env, err := celEnvironment()
	if err != nil {
		return nil, err
	}
	ast, issues := env.Compile(script)
	if issues != nil && issues.Err() != nil {
		return nil, &InvalidParamsError{Msg: "celFilter: " + issues.Err().Error()}
	}
	if out := ast.OutputType(); !out.IsExactType(types.BoolType) && !out.IsExactType(types.DynType) {
		return nil, &InvalidParamsError{Msg: "celFilter must return a boolean, got " + out.String()}
	}
	program, err := env.Program(ast, cel.CostLimit(celFilterCostLimit))
	if err != nil {
		return nil, &InvalidParamsError{Msg: "celFilter: " + err.Error()}
	}
	return &celFilter{program: program}, nil
}

// match evaluates the filter. An evaluation error (missing map key, wrong
// type, cost limit) is returned so the caller can count it as kafbat's
// filterApplyErrors instead of failing the whole scan.
func (f *celFilter) match(record celRecord) (bool, error) {
	out, _, err := f.program.Eval(map[string]any{"record": celRecordArgs(record)})
	if err != nil {
		return false, err
	}
	matched, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("filter returned %v instead of a boolean", out.Value())
	}
	return matched, nil
}

func celRecordArgs(record celRecord) map[string]any {
	args := map[string]any{
		"partition":   int64(record.Partition),
		"offset":      record.Offset,
		"timestampMs": record.TimestampMs,
	}
	if record.Key != nil {
		text := celText(record.Key)
		args["keyAsText"] = text
		args["key"] = celParseJSONOrText(text)
	}
	if record.Value != nil {
		text := celText(record.Value)
		args["valueAsText"] = text
		args["value"] = celParseJSONOrText(text)
	}
	headers := record.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	args["headers"] = headers
	return args
}

// celText renders bytes as text; invalid UTF-8 is replaced rather than
// rejected so binary payloads can still be filtered on other fields.
func celText(data []byte) string {
	if utf8.Valid(data) {
		return string(data)
	}
	return strings.ToValidUTF8(string(data), "\uFFFD")
}

// celParseJSONOrText mirrors kafbat parseToJsonOrReturnAsIs: JSON objects,
// arrays and scalars become CEL values (integers stay int, like kafbat's
// USE_LONG_FOR_INTS); anything else stays a string.
func celParseJSONOrText(text string) any {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return text
	}
	decoder := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	decoder.UseNumber()
	var parsed any
	if err := decoder.Decode(&parsed); err != nil || decoder.More() {
		return text
	}
	return celNormalizeJSON(parsed)
}

func celNormalizeJSON(value any) any {
	switch typed := value.(type) {
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return integer
		}
		if float, err := typed.Float64(); err == nil {
			return float
		}
		return typed.String()
	case map[string]any:
		for key, item := range typed {
			typed[key] = celNormalizeJSON(item)
		}
		return typed
	case []any:
		for index, item := range typed {
			typed[index] = celNormalizeJSON(item)
		}
		return typed
	default:
		// nil → CEL null; bool and string pass through.
		return typed
	}
}

// celRecordFromKafka builds the evaluation input from a fetched record and
// its decoded value.
func celRecordFromKafka(record *kgo.Record, value []byte) celRecord {
	input := celRecord{
		Partition:   record.Partition,
		Offset:      record.Offset,
		TimestampMs: record.Timestamp.UnixMilli(),
		Key:         record.Key,
		Headers:     recordHeadersMap(record.Headers),
	}
	if record.Value != nil {
		input.Value = value
		if input.Value == nil {
			input.Value = []byte{}
		}
	}
	return input
}

// FilterTestRequest is kafka/messages/filter/test (kafbat
// executeSmartFilterTest): evaluate a script against a hand-written sample.
type FilterTestRequest struct {
	ConnectionID string            `json:"connectionId,omitempty"`
	FilterCode   string            `json:"filterCode"`
	Key          *string           `json:"key,omitempty"`
	Value        *string           `json:"value,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	Partition    int32             `json:"partition,omitempty"`
	Offset       int64             `json:"offset,omitempty"`
	TimestampMs  int64             `json:"timestampMs,omitempty"`
}

// FilterTestResult mirrors kafbat SmartFilterTestExecutionResult.
type FilterTestResult struct {
	Result bool   `json:"result"`
	Error  string `json:"error,omitempty"`
}

// TestCelFilter compiles and evaluates a script on a sample record. Compile
// and evaluation problems are reported in Error (not as RPC errors) so the
// editor can show them inline, as kafbat does.
func TestCelFilter(req FilterTestRequest) FilterTestResult {
	if strings.TrimSpace(req.FilterCode) == "" {
		return FilterTestResult{Error: "filterCode is required"}
	}
	filter, err := compileCelFilter(req.FilterCode)
	if err != nil {
		var invalid *InvalidParamsError
		if errors.As(err, &invalid) {
			return FilterTestResult{Error: invalid.Msg}
		}
		return FilterTestResult{Error: err.Error()}
	}
	sample := celRecord{Partition: req.Partition, Offset: req.Offset, TimestampMs: req.TimestampMs, Headers: req.Headers}
	if req.Key != nil {
		sample.Key = []byte(*req.Key)
	}
	if req.Value != nil {
		sample.Value = []byte(*req.Value)
	}
	matched, err := filter.match(sample)
	if err != nil {
		return FilterTestResult{Error: err.Error()}
	}
	return FilterTestResult{Result: matched}
}
