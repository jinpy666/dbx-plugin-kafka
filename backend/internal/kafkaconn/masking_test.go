package kafkaconn

import (
	"errors"
	"strings"
	"testing"
)

func mustMasking(t *testing.T, raw string) *dataMasking {
	t.Helper()
	_, masking, err := parseDataMasking(raw)
	if err != nil {
		t.Fatal(err)
	}
	return masking
}

// Cases ported from kafbat MaskTest / ReplaceTest / RemoveTest / DataMaskingTest.
func TestMaskingKafbatPolicies(t *testing.T) {
	cases := []struct {
		name, rules, topic, input, want string
	}{
		{"mask selected fields recursively", `[{"type":"MASK","fields":["id","name"],"topicValuesPattern":".*"}]`, "t",
			`{ "id": 123, "name": { "first": "James", "surname": "Bond777!"}}`, `{"id":"nnn","name":{"first":"Xxxxx","surname":"Xxxxnnn-"}}`},
		{"mask inside arrays", `[{"type":"MASK","fields":["id","name"],"topicValuesPattern":".*"}]`, "t",
			`[{ "id": 123, "f2": 234}, { "name": "1.2", "f2": 345} ]`, `[{"id":"nnn","f2":234},{"name":"n-n","f2":345}]`},
		{"mask nested field only", `[{"type":"MASK","fields":["name"],"topicValuesPattern":".*"}]`, "t",
			`{ "outer": { "f1": "James", "name": "Bond777!"}}`, `{"outer":{"f1":"James","name":"Xxxxnnn-"}}`},
		{"mask all fields", `[{"type":"MASK","topicValuesPattern":".*"}]`, "t",
			`{ "outer": { "f1": "James", "name": "Bond777!"}}`, `{"outer":{"f1":"Xxxxx","name":"Xxxxnnn-"}}`},
		{"mask plain string keeps spaces", `[{"type":"MASK","topicValuesPattern":".*"}]`, "t", `Some string?!1`, `Xxxx xxxxxx--n`},
		{"mask scalar json", `[{"type":"MASK","topicValuesPattern":".*"}]`, "t", `1.24343`, `n-nnnnn`},
		{"custom mask chars", `[{"type":"MASK","maskingCharsReplacement":["A","a","9","_"],"topicValuesPattern":".*"}]`, "t", `Ab1!`, `Aa9_`},
		{"replace selected fields", `[{"type":"REPLACE","fields":["id","name"],"topicValuesPattern":".*"}]`, "t",
			`{ "id": 123, "name": { "first": "James"}, "f": 1}`, `{"id":"***DATA_MASKED***","name":{"first":"***DATA_MASKED***"},"f":1}`},
		{"replace string with custom replacement", `[{"type":"REPLACE","replacement":"<hidden>","topicValuesPattern":".*"}]`, "t", `secret`, `<hidden>`},
		{"remove fields by pattern", `[{"type":"REMOVE","fieldsNamePattern":"pass.*","topicValuesPattern":".*"}]`, "t",
			`{"user":"a","password":"x","nested":{"passphrase":"y","k":[{"pass":1,"keep":2}]}}`, `{"user":"a","nested":{"k":[{"keep":2}]}}`},
		{"remove on plain string", `[{"type":"REMOVE","topicValuesPattern":".*"}]`, "t", `text`, `null`},
		{"topic pattern must match whole name", `[{"type":"REPLACE","topicValuesPattern":"orders"}]`, "orders-dlq", `x`, `x`},
		{"several masks apply in order to json", `[{"type":"REMOVE","fields":["a"],"topicValuesPattern":".*"},{"type":"REPLACE","fields":["b"],"replacement":"R","topicValuesPattern":"t.*"}]`, "t1",
			`{"a":1,"b":2,"c":3}`, `{"b":"R","c":3}`},
		{"first mask only for non-json", `[{"type":"REPLACE","replacement":"one","topicValuesPattern":".*"},{"type":"REPLACE","replacement":"two","topicValuesPattern":".*"}]`, "t", `text`, `one`},
		{"keeps field order and unicode", `[{"type":"REPLACE","fields":["z"],"topicValuesPattern":".*"}]`, "t", `{"z":"1","a":"<é>","m":null}`, `{"z":"***DATA_MASKED***","a":"<é>","m":null}`},
	}
	for _, tc := range cases {
		masker := mustMasking(t, tc.rules).forTopic(tc.topic)
		got := tc.input
		if masker != nil {
			got = string(masker.maskValue([]byte(tc.input)))
		}
		if got != tc.want {
			t.Fatalf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
}

func TestMaskingKeysAndValuesSeparately(t *testing.T) {
	masking := mustMasking(t, `[{"type":"REPLACE","replacement":"K","topicKeysPattern":"users"},{"type":"MASK","fields":["email"],"topicValuesPattern":"users|audit"}]`)
	users := masking.forTopic("users")
	if !users.masksKey() || !users.masksValue() {
		t.Fatal("users should mask key and value")
	}
	if got := string(users.maskKey([]byte("alice"))); got != "K" {
		t.Fatalf("key=%s", got)
	}
	audit := masking.forTopic("audit")
	if audit.masksKey() || !audit.masksValue() {
		t.Fatal("audit should mask value only")
	}
	if masking.forTopic("orders") != nil {
		t.Fatal("unrelated topic must not be masked")
	}
	if users.maskKey(nil) != nil || users.maskValue(nil) != nil {
		t.Fatal("null key/tombstone must stay null")
	}
	var nilMasking *dataMasking
	if nilMasking.forTopic("users") != nil {
		t.Fatal("no config means no masking")
	}
}

func TestMaskingConfigValidation(t *testing.T) {
	for _, raw := range []string{
		`{}`,
		`[{"type":"HIDE","topicValuesPattern":".*"}]`,
		`[{"type":"MASK"}]`,
		`[{"type":"MASK","topicValuesPattern":"("}]`,
		`[{"type":"MASK","fields":["a"],"fieldsNamePattern":"b","topicValuesPattern":".*"}]`,
		`[{"type":"MASK","maskingCharsReplacement":["X"],"topicValuesPattern":".*"}]`,
		`[{"type":"MASK","topicValuePattern":".*"}]`, // typo in key must not silently disable masking
	} {
		_, _, err := parseDataMasking(raw)
		var invalid *InvalidParamsError
		if !errors.As(err, &invalid) {
			t.Fatalf("%s: want InvalidParamsError, got %v", raw, err)
		}
	}
	if rules, masking, err := parseDataMasking("  "); rules != nil || masking != nil || err != nil {
		t.Fatal("blank config means no masking")
	}
}

func TestMaskingBinaryValueDoesNotLeakRawBytes(t *testing.T) {
	masker := mustMasking(t, `[{"type":"MASK","topicValuesPattern":".*"}]`).forTopic("t")
	got := string(masker.maskValue([]byte{0xff, 'A', 'b', '1'}))
	if strings.ContainsAny(got, "Ab1") || got != "-Xxn" {
		t.Fatalf("got %q", got)
	}
}
