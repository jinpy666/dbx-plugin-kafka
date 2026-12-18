package kafkaconn

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCelFilterKafbatScripts(t *testing.T) {
	sample := celRecord{
		Partition: 2, Offset: 42, TimestampMs: 1700000000000,
		Key:     []byte("eu-123"),
		Value:   []byte(`{"status":"FAILED","amount":12,"price":9.5,"items":[{"sku":"A"},{"sku":"B"}],"customer":{"tier":"gold"}}`),
		Headers: map[string]string{"trace": "abc"},
	}
	cases := []struct {
		script string
		want   bool
	}{
		{`record.value.status == "FAILED"`, true},
		{`record.value.amount > 10`, true},
		{`record.value.price < 10.0`, true},
		{`record.value.items.exists(i, i.sku == "B")`, true},
		{`record.value.customer.tier in ["gold", "platinum"]`, true},
		{`has(record.key) && record.keyAsText.startsWith("eu-")`, true},
		{`record.key == "eu-123"`, true},
		{`record.headers["trace"] == "abc"`, true},
		{`"missing" in record.headers`, false},
		{`record.partition == 2 && record.offset >= 40`, true},
		{`record.timestampMs > 1600000000000`, true},
		{`record.valueAsText.contains("FAILED")`, true},
		{`record.valueAsText.lowerAscii().contains("failed")`, true}, // strings extension
		{`base64.encode(b"hi") == "aGk="`, true},                     // encoders extension
	}
	for _, tc := range cases {
		filter, err := compileCelFilter(tc.script)
		if err != nil {
			t.Fatalf("%s: compile: %v", tc.script, err)
		}
		got, err := filter.match(sample)
		if err != nil || got != tc.want {
			t.Fatalf("%s: got %v err %v, want %v", tc.script, got, err, tc.want)
		}
	}
}

func TestCelFilterNullAndTextValues(t *testing.T) {
	filter, err := compileCelFilter(`!has(record.key) && record.value == "plain text"`)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := filter.match(celRecord{Value: []byte("plain text")}); err != nil || !ok {
		t.Fatalf("null key/plain value: %v %v", ok, err)
	}
	tombstone, _ := compileCelFilter(`!has(record.value)`)
	if ok, err := tombstone.match(celRecord{Key: []byte("k")}); err != nil || !ok {
		t.Fatalf("tombstone: %v %v", ok, err)
	}
}

func TestCelFilterCompileAndEvaluationErrors(t *testing.T) {
	for _, script := range []string{`record.value ==`, `record.offset + 1`, `"text"`, strings.Repeat("a", celFilterMaxScript+1)} {
		_, err := compileCelFilter(script)
		var invalid *InvalidParamsError
		if !errors.As(err, &invalid) {
			t.Fatalf("%q: want InvalidParamsError, got %v", script, err)
		}
	}
	if filter, err := compileCelFilter("  "); filter != nil || err != nil {
		t.Fatal("blank script must mean no filter")
	}
	filter, _ := compileCelFilter(`record.value.missing == 1`)
	if ok, err := filter.match(celRecord{Value: []byte(`{"a":1}`)}); err == nil || ok {
		t.Fatalf("missing field must be an evaluation error, got %v %v", ok, err)
	}
	dynamic, _ := compileCelFilter(`record.value`)
	if _, err := dynamic.match(celRecord{Value: []byte(`"text"`)}); err == nil {
		t.Fatal("non-boolean result must be an error")
	}
}

func TestCelFilterTestEndpoint(t *testing.T) {
	result := TestCelFilter(FilterTestRequest{FilterCode: `record.value.n == 3 && record.headers.h == "x"`, Value: strPtr(`{"n":3}`), Headers: map[string]string{"h": "x"}})
	if !result.Result || result.Error != "" {
		t.Fatalf("match: %+v", result)
	}
	if result := TestCelFilter(FilterTestRequest{FilterCode: `record.value ==`}); result.Result || !strings.Contains(result.Error, "celFilter") {
		t.Fatalf("compile error: %+v", result)
	}
	if result := TestCelFilter(FilterTestRequest{FilterCode: `record.value.n == 1`, Value: strPtr(`{}`)}); result.Error == "" {
		t.Fatalf("eval error: %+v", result)
	}
	if result := TestCelFilter(FilterTestRequest{}); result.Error == "" {
		t.Fatal("blank code must report an error")
	}
}

func TestCelRecordFromKafkaUsesDecodedValue(t *testing.T) {
	record := &kgo.Record{Partition: 1, Offset: 7, Timestamp: time.UnixMilli(1234), Key: []byte("k"), Value: []byte{0x1f, 0x8b}, Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("v")}}}
	input := celRecordFromKafka(record, []byte(`{"ok":true}`))
	filter, _ := compileCelFilter(`record.value.ok && record.headers.h == "v" && record.timestampMs == 1234`)
	if ok, err := filter.match(input); err != nil || !ok {
		t.Fatalf("decoded value: %v %v", ok, err)
	}
	tombstone := celRecordFromKafka(&kgo.Record{Key: []byte("k")}, nil)
	if tombstone.Value != nil {
		t.Fatal("null value must stay null")
	}
}

func TestConsumeParamsCelValidation(t *testing.T) {
	params := ConsumeParams{ConnectionID: "c", Topic: "t", CelFilter: "record.value =="}
	var invalid *InvalidParamsError
	if err := validateConsumeParams(params); !errors.As(err, &invalid) {
		t.Fatalf("want InvalidParamsError, got %v", err)
	}
	params.CelFilter = `record.offset > 1`
	if !hasConsumeFilter(params) || consumeRecentBrowsesLatest(params) {
		t.Fatal("a CEL filter must count as a filter")
	}
}
