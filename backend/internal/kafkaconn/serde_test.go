package kafkaconn

import (
	"bytes"
	"strings"
	"testing"

	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestSerdeNumbersUUIDHexBase64(t *testing.T) {
	cases := []struct {
		serde string
		in    []byte
		want  string
	}{
		{"int32", []byte{0xff, 0xff, 0xff, 0xfe}, "-2"},
		{"uint32", []byte{0xff, 0xff, 0xff, 0xfe}, "4294967294"},
		{"int64", []byte{0, 0, 0, 0, 0, 0, 0x01, 0x00}, "256"},
		{"uint64", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, "18446744073709551615"},
		{"uuid", []byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00}, "123e4567-e89b-12d3-a456-426614174000"},
		{"hex", []byte{0x0a, 0x1b, 0xff}, "0A 1B FF"},
		{"base64", []byte("hi"), "aGk="},
	}
	for _, tc := range cases {
		got, err := deserialize(tc.serde, tc.in, nil, false)
		if err != nil || string(got) != tc.want {
			t.Fatalf("%s: got %q err %v, want %q", tc.serde, got, err, tc.want)
		}
	}
	for _, serde := range []string{"int32", "int64", "uint32", "uint64", "uuid"} {
		if _, err := deserialize(serde, []byte{1, 2, 3}, nil, false); err == nil {
			t.Fatalf("%s: wrong length must fail", serde)
		}
	}
	if got, _ := deserialize("int32", nil, nil, false); got != nil {
		t.Fatal("null stays null")
	}
}

func TestSerdeMessagePack(t *testing.T) {
	// {"name":"Bob","age":42,"tags":["a",true,null],"score":1.5,"neg":-3,"bin":<0x01 0x02>}
	data := []byte{0x86,
		0xa4, 'n', 'a', 'm', 'e', 0xa3, 'B', 'o', 'b',
		0xa3, 'a', 'g', 'e', 0x2a,
		0xa4, 't', 'a', 'g', 's', 0x93, 0xa1, 'a', 0xc3, 0xc0,
		0xa5, 's', 'c', 'o', 'r', 'e', 0xcb, 0x3f, 0xf8, 0, 0, 0, 0, 0, 0,
		0xa3, 'n', 'e', 'g', 0xfd,
		0xa3, 'b', 'i', 'n', 0xc4, 0x02, 0x01, 0x02,
	}
	got, err := deserialize("msgpack", data, nil, false)
	want := `{"name":"Bob","age":42,"tags":["a",true,null],"score":1.5,"neg":-3,"bin":"AQI="}`
	if err != nil || string(got) != want {
		t.Fatalf("got %s err %v", got, err)
	}
	if _, err := deserialize("msgpack", []byte{0x92, 0x01}, nil, false); err == nil {
		t.Fatal("truncated msgpack must fail")
	}
	if _, err := deserialize("msgpack", []byte{0x01, 0x02}, nil, false); err == nil {
		t.Fatal("trailing bytes must fail")
	}
}

func TestSerdeProtobufRaw(t *testing.T) {
	var nested []byte
	nested = protowire.AppendTag(nested, 1, protowire.VarintType)
	nested = protowire.AppendVarint(nested, 7)
	var msg []byte
	msg = protowire.AppendTag(msg, 1, protowire.VarintType)
	msg = protowire.AppendVarint(msg, 150)
	msg = protowire.AppendTag(msg, 2, protowire.BytesType)
	msg = protowire.AppendBytes(msg, []byte("testing\n"))
	msg = protowire.AppendTag(msg, 3, protowire.BytesType)
	msg = protowire.AppendBytes(msg, nested)
	msg = protowire.AppendTag(msg, 4, protowire.Fixed32Type)
	msg = protowire.AppendFixed32(msg, 1)
	msg = protowire.AppendTag(msg, 5, protowire.Fixed64Type)
	msg = protowire.AppendFixed64(msg, 2)
	got, err := deserialize("protobuf-raw", msg, nil, false)
	want := "1: 150\n2: \"testing\\n\"\n3 {\n  1: 7\n}\n4: 0x00000001\n5: 0x0000000000000002\n"
	if err != nil || string(got) != want {
		t.Fatalf("got %q err %v", got, err)
	}
	if _, err := deserialize("protobuf-raw", []byte("plain text"), nil, false); err == nil {
		t.Fatal("text is not protobuf")
	}
}

func TestSerdeAvroEmbedded(t *testing.T) {
	codec, err := goavro.NewCodec(`{"type":"record","name":"User","fields":[{"name":"name","type":"string"},{"name":"age","type":["null","int"]}]}`)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	writer, err := goavro.NewOCFWriter(goavro.OCFConfig{W: &buf, Codec: codec})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Append([]any{map[string]any{"name": "Ann", "age": goavro.Union("int", 30)}}); err != nil {
		t.Fatal(err)
	}
	got, err := deserialize("avro-embedded", buf.Bytes(), nil, false)
	if err != nil || string(got) != `{"name":"Ann","age":{"int":30}}` {
		t.Fatalf("got %s err %v", got, err)
	}
	nested, err := goavro.NewCodec(`{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"},{"name":"zeta","type":"int"},{"name":"customer","type":["null",{"type":"record","name":"Customer","fields":[{"name":"name","type":"string"},{"name":"age","type":"int"}]}]},{"name":"items","type":{"type":"array","items":"shop.Customer"}},{"name":"tags","type":{"type":"map","values":"int"}}]}`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ { // map iteration order varies between runs
		buf.Reset()
		writer, _ = goavro.NewOCFWriter(goavro.OCFConfig{W: &buf, Codec: nested})
		customer := map[string]any{"name": "Ann", "age": 30}
		if err := writer.Append([]any{map[string]any{"id": "o1", "zeta": 1, "customer": goavro.Union("shop.Customer", customer), "items": []any{customer}, "tags": map[string]any{"b": 2, "a": 1}}}); err != nil {
			t.Fatal(err)
		}
		got, err = deserialize("avro-embedded", buf.Bytes(), nil, false)
		want := `{"id":"o1","zeta":1,"customer":{"shop.Customer":{"name":"Ann","age":30}},"items":[{"name":"Ann","age":30}],"tags":{"a":1,"b":2}}`
		if err != nil || string(got) != want {
			t.Fatalf("got %s err %v", got, err)
		}
	}
	if _, err := deserialize("avro-embedded", []byte("nope"), nil, false); err == nil {
		t.Fatal("non-OCF input must fail")
	}
}

func TestSerdeConsumerOffsets(t *testing.T) {
	commitKey := kmsg.NewOffsetCommitKey()
	commitKey.Version, commitKey.Group, commitKey.Topic, commitKey.Partition = 1, "g1", "orders", 3
	keyBytes := commitKey.AppendTo(nil)
	got, err := deserialize("consumer-offsets", keyBytes, nil, true)
	if err != nil || string(got) != `{"group":"g1","topic":"orders","partition":3}` {
		t.Fatalf("commit key: %s %v", got, err)
	}
	commitValue := kmsg.NewOffsetCommitValue()
	commitValue.Version, commitValue.Offset, commitValue.LeaderEpoch, commitValue.Metadata, commitValue.CommitTimestamp = 3, 42, 5, "", 1700000000000
	got, err = deserialize("consumer-offsets", commitValue.AppendTo(nil), keyBytes, false)
	if err != nil || string(got) != `{"offset":42,"leader_epoch":5,"metadata":"","commit_timestamp":1700000000000}` {
		t.Fatalf("commit value: %s %v", got, err)
	}
	groupKey := kmsg.NewGroupMetadataKey()
	groupKey.Version, groupKey.Group = 2, "g1"
	groupKeyBytes := groupKey.AppendTo(nil)
	if got, err := deserialize("consumer-offsets", groupKeyBytes, nil, true); err != nil || string(got) != `{"group":"g1"}` {
		t.Fatalf("group key: %s %v", got, err)
	}
	protocol, leader := "range", "m1"
	groupValue := kmsg.NewGroupMetadataValue()
	groupValue.Version, groupValue.ProtocolType, groupValue.Generation, groupValue.Protocol, groupValue.Leader = 3, "consumer", 4, &protocol, &leader
	member := kmsg.NewGroupMetadataValueMember()
	member.MemberID, member.ClientID, member.ClientHost, member.RebalanceTimeoutMillis, member.SessionTimeoutMillis = "m1", "c1", "/10.0.0.1", 300000, 45000
	groupValue.Members = append(groupValue.Members, member)
	got, err = deserialize("consumer-offsets", groupValue.AppendTo(nil), groupKeyBytes, false)
	if err != nil || !strings.Contains(string(got), `"protocol":"range","leader":"m1"`) || !strings.Contains(string(got), `"member_id":"m1","group_instance_id":null,"client_id":"c1"`) {
		t.Fatalf("group value: %s %v", got, err)
	}
}

func TestConsumeSerdeValidation(t *testing.T) {
	if _, _, err := consumeSerdes(ConsumeParams{KeySerde: "Int64", ValueSerde: "MSGPACK"}); err != nil {
		t.Fatalf("case-insensitive names: %v", err)
	}
	if _, _, err := consumeSerdes(ConsumeParams{ValueSerde: "xml"}); err == nil {
		t.Fatal("unknown serde must fail")
	}
	if _, _, err := consumeSerdes(ConsumeParams{ValueSerde: "hex", Schema: &SchemaRef{Subject: "s"}}); err == nil {
		t.Fatal("valueSerde with schema must fail")
	}
	if key, value, err := consumeSerdes(ConsumeParams{KeySerde: "string"}); key != "" || value != "" || err != nil {
		t.Fatal("string is the default")
	}
}
