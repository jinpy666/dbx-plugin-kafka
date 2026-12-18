package kafkaconn

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/encoding/protowire"
)

// Built-in SerDes (kafbat io.kafbat.ui.serdes.builtin), selected per consume
// with keySerde / valueSerde. They run after the transport decode
// (decode=base64 / decompression) and turn bytes into display text:
//
//	string            bytes as UTF-8 text (default)
//	hex               "0A 1B ..." (kafbat HexSerde defaults: space, upper case)
//	base64            bytes as base64 text
//	int32 / int64     big-endian signed integers
//	uint32 / uint64   big-endian unsigned integers
//	uuid              16-byte binary UUID, most significant bits first
//	msgpack           MessagePack → JSON
//	protobuf-raw      protobuf wire format without a schema, protoc --decode_raw text
//	avro-embedded     Avro object container file with embedded schema → JSON (first record)
//	consumer-offsets  __consumer_offsets keys/values → JSON
//
// Schema Registry decoding (schema=...) stays a separate, exclusive option.

var serdeNames = []string{"string", "hex", "base64", "int32", "int64", "uint32", "uint64", "uuid", "msgpack", "protobuf-raw", "avro-embedded", "consumer-offsets"}

// normalizeSerde validates a serde name ("" = string).
func normalizeSerde(field, name string) (string, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || name == "string" {
		return "", nil
	}
	for _, known := range serdeNames {
		if name == known {
			return name, nil
		}
	}
	return "", errf("%s must be one of %s", field, strings.Join(serdeNames, ", "))
}

// deserialize converts data with the named serde. key is the record's raw key
// (consumer-offsets values need it to tell commit and group metadata apart).
// nil data (null key, tombstone) stays nil.
func deserialize(serde string, data []byte, key []byte, isKey bool) ([]byte, error) {
	if data == nil || serde == "" {
		return data, nil
	}
	switch serde {
	case "hex":
		return []byte(formatHex(data)), nil
	case "base64":
		return []byte(base64.StdEncoding.EncodeToString(data)), nil
	case "int32":
		if len(data) != 4 {
			return nil, fmt.Errorf("int32 needs 4 bytes, got %d", len(data))
		}
		return []byte(strconv.FormatInt(int64(int32(binary.BigEndian.Uint32(data))), 10)), nil
	case "uint32":
		if len(data) != 4 {
			return nil, fmt.Errorf("uint32 needs 4 bytes, got %d", len(data))
		}
		return []byte(strconv.FormatUint(uint64(binary.BigEndian.Uint32(data)), 10)), nil
	case "int64":
		if len(data) != 8 {
			return nil, fmt.Errorf("int64 needs 8 bytes, got %d", len(data))
		}
		return []byte(strconv.FormatInt(int64(binary.BigEndian.Uint64(data)), 10)), nil
	case "uint64":
		if len(data) != 8 {
			return nil, fmt.Errorf("uint64 needs 8 bytes, got %d", len(data))
		}
		return []byte(strconv.FormatUint(binary.BigEndian.Uint64(data), 10)), nil
	case "uuid":
		id, err := uuid.FromBytes(data)
		if err != nil {
			return nil, fmt.Errorf("uuid needs 16 bytes, got %d", len(data))
		}
		return []byte(id.String()), nil
	case "msgpack":
		return msgpackToJSON(data)
	case "protobuf-raw":
		return protobufRawText(data)
	case "avro-embedded":
		return avroEmbeddedToJSON(data)
	case "consumer-offsets":
		if isKey {
			return consumerOffsetsKeyJSON(data)
		}
		return consumerOffsetsValueJSON(data, key)
	}
	return data, nil
}

func formatHex(data []byte) string {
	var out strings.Builder
	out.Grow(len(data) * 3)
	for i, b := range data {
		if i > 0 {
			out.WriteByte(' ')
		}
		out.WriteString(strings.ToUpper(hex.EncodeToString([]byte{b})))
	}
	return out.String()
}

// --- protobuf raw (Java TextFormat of UnknownFieldSet) ---

func protobufRawText(data []byte) ([]byte, error) {
	if !validProtoMessage(data, 0) {
		return nil, errors.New("not a valid protobuf message")
	}
	var out strings.Builder
	writeProtoFields(&out, data, 0)
	return []byte(out.String()), nil
}

const protoMaxDepth = 64

// validProtoMessage reports whether data parses fully as protobuf fields.
func validProtoMessage(data []byte, depth int) bool {
	if depth > protoMaxDepth {
		return false
	}
	for len(data) > 0 {
		number, wireType, n := protowire.ConsumeTag(data)
		if n < 0 || number <= 0 {
			return false
		}
		data = data[n:]
		if wireType == protowire.EndGroupType {
			return false
		}
		m := protowire.ConsumeFieldValue(number, wireType, data)
		if m < 0 {
			return false
		}
		data = data[m:]
	}
	return true
}

func writeProtoFields(out *strings.Builder, data []byte, depth int) {
	indent := strings.Repeat("  ", depth)
	for len(data) > 0 {
		number, wireType, n := protowire.ConsumeTag(data)
		data = data[n:]
		switch wireType {
		case protowire.VarintType:
			value, m := protowire.ConsumeVarint(data)
			data = data[m:]
			fmt.Fprintf(out, "%s%d: %d\n", indent, number, value)
		case protowire.Fixed32Type:
			value, m := protowire.ConsumeFixed32(data)
			data = data[m:]
			fmt.Fprintf(out, "%s%d: 0x%08x\n", indent, number, value)
		case protowire.Fixed64Type:
			value, m := protowire.ConsumeFixed64(data)
			data = data[m:]
			fmt.Fprintf(out, "%s%d: 0x%016x\n", indent, number, value)
		case protowire.BytesType:
			value, m := protowire.ConsumeBytes(data)
			data = data[m:]
			if validProtoMessage(value, depth+1) {
				fmt.Fprintf(out, "%s%d {\n", indent, number)
				writeProtoFields(out, value, depth+1)
				fmt.Fprintf(out, "%s}\n", indent)
			} else {
				fmt.Fprintf(out, "%s%d: \"%s\"\n", indent, number, escapeProtoBytes(value))
			}
		case protowire.StartGroupType:
			value, m := protowire.ConsumeGroup(number, data)
			data = data[m:]
			fmt.Fprintf(out, "%s%d {\n", indent, number)
			writeProtoFields(out, value, depth+1)
			fmt.Fprintf(out, "%s}\n", indent)
		}
	}
}

// escapeProtoBytes mirrors Java TextFormat.escapeBytes.
func escapeProtoBytes(data []byte) string {
	var out strings.Builder
	for _, b := range data {
		switch b {
		case 0x07:
			out.WriteString(`\a`)
		case '\b':
			out.WriteString(`\b`)
		case '\f':
			out.WriteString(`\f`)
		case '\n':
			out.WriteString(`\n`)
		case '\r':
			out.WriteString(`\r`)
		case '\t':
			out.WriteString(`\t`)
		case 0x0b:
			out.WriteString(`\v`)
		case '\\':
			out.WriteString(`\\`)
		case '\'':
			out.WriteString(`\'`)
		case '"':
			out.WriteString(`\"`)
		default:
			if b >= 0x20 && b < 0x7f {
				out.WriteByte(b)
			} else {
				fmt.Fprintf(&out, "\\%03o", b)
			}
		}
	}
	return out.String()
}

// --- Avro object container file ---

func avroEmbeddedToJSON(data []byte) ([]byte, error) {
	reader, err := goavro.NewOCFReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("not an Avro object container: %w", err)
	}
	if !reader.Scan() {
		if err := reader.Err(); err != nil {
			return nil, err
		}
		return []byte("null"), nil // header only, like kafbat
	}
	record, err := reader.Read()
	if err != nil {
		return nil, err
	}
	text, err := reader.Codec().TextualFromNative(nil, record)
	if err != nil {
		return nil, err
	}
	// goavro writes record fields in map order; restore the schema order so
	// the output is stable (kafbat/Jackson keep declaration order).
	var schema any
	if err := json.Unmarshal([]byte(reader.Codec().Schema()), &schema); err != nil {
		return text, nil
	}
	var out bytes.Buffer
	if err := writeAvroOrdered(&out, schema, text, map[string]any{}); err != nil {
		return text, nil
	}
	return out.Bytes(), nil
}

// writeAvroOrdered re-emits Avro textual JSON following the schema: record
// fields in declaration order, union branches and named types resolved.
func writeAvroOrdered(out *bytes.Buffer, schema any, value json.RawMessage, named map[string]any) error {
	switch sc := schema.(type) {
	case string:
		ref, ok := named[sc]
		if !ok { // inline records inherit the enclosing namespace
			ref, ok = named[sc[strings.LastIndex(sc, ".")+1:]]
		}
		if ok {
			return writeAvroOrdered(out, ref, value, named)
		}
	case []any: // union: {"branch": value} or null
		var wrapped map[string]json.RawMessage
		if json.Unmarshal(value, &wrapped) == nil && len(wrapped) == 1 {
			for branch, inner := range wrapped {
				for _, candidate := range sc {
					if name := avroTypeName(candidate); name == branch || strings.HasSuffix(branch, "."+name) {
						out.WriteString("{")
						key, _ := json.Marshal(branch)
						out.Write(key)
						out.WriteString(":")
						if err := writeAvroOrdered(out, candidate, inner, named); err != nil {
							return err
						}
						out.WriteString("}")
						return nil
					}
				}
			}
		}
	case map[string]any:
		kind, _ := sc["type"].(string)
		if name, ok := sc["name"].(string); ok && (kind == "record" || kind == "error" || kind == "enum" || kind == "fixed") {
			named[name] = sc
			if ns, ok := sc["namespace"].(string); ok && ns != "" && !strings.Contains(name, ".") {
				named[ns+"."+name] = sc
			}
		}
		switch kind {
		case "record", "error":
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(value, &fields); err != nil {
				return err
			}
			list, _ := sc["fields"].([]any)
			out.WriteString("{")
			for i, raw := range list {
				field, _ := raw.(map[string]any)
				name, _ := field["name"].(string)
				if i > 0 {
					out.WriteString(",")
				}
				key, _ := json.Marshal(name)
				out.Write(key)
				out.WriteString(":")
				if err := writeAvroOrdered(out, field["type"], fields[name], named); err != nil {
					return err
				}
			}
			out.WriteString("}")
			return nil
		case "array":
			var items []json.RawMessage
			if err := json.Unmarshal(value, &items); err != nil {
				return err
			}
			out.WriteString("[")
			for i, item := range items {
				if i > 0 {
					out.WriteString(",")
				}
				if err := writeAvroOrdered(out, sc["items"], item, named); err != nil {
					return err
				}
			}
			out.WriteString("]")
			return nil
		case "map":
			var entries map[string]json.RawMessage
			if err := json.Unmarshal(value, &entries); err != nil {
				return err
			}
			keys := make([]string, 0, len(entries))
			for k := range entries {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			out.WriteString("{")
			for i, k := range keys {
				if i > 0 {
					out.WriteString(",")
				}
				key, _ := json.Marshal(k)
				out.Write(key)
				out.WriteString(":")
				if err := writeAvroOrdered(out, sc["values"], entries[k], named); err != nil {
					return err
				}
			}
			out.WriteString("}")
			return nil
		}
	}
	out.Write(value)
	return nil
}

// avroTypeName is the branch key goavro uses for a union member.
func avroTypeName(schema any) string {
	switch sc := schema.(type) {
	case string:
		return sc
	case map[string]any:
		name, _ := sc["name"].(string)
		if ns, ok := sc["namespace"].(string); ok && ns != "" && name != "" && !strings.Contains(name, ".") {
			return ns + "." + name
		}
		if name != "" {
			return name
		}
		kind, _ := sc["type"].(string)
		return kind
	}
	return ""
}

// --- MessagePack ---

func msgpackToJSON(data []byte) ([]byte, error) {
	decoder := msgpackDecoder{data: data}
	value, err := decoder.value(0)
	if err != nil {
		return nil, err
	}
	if decoder.pos != len(data) {
		return nil, fmt.Errorf("msgpack: %d trailing bytes", len(data)-decoder.pos)
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

type msgpackDecoder struct {
	data []byte
	pos  int
}

var errMsgpackShort = errors.New("msgpack: unexpected end of data")

func (d *msgpackDecoder) take(n int) ([]byte, error) {
	if n < 0 || d.pos+n > len(d.data) {
		return nil, errMsgpackShort
	}
	out := d.data[d.pos : d.pos+n]
	d.pos += n
	return out, nil
}

func (d *msgpackDecoder) uint(n int) (uint64, error) {
	raw, err := d.take(n)
	if err != nil {
		return 0, err
	}
	var value uint64
	for _, b := range raw {
		value = value<<8 | uint64(b)
	}
	return value, nil
}

// orderedMap keeps msgpack map order in the JSON output.
type orderedMap struct {
	keys   []string
	values []any
}

func (m orderedMap) MarshalJSON() ([]byte, error) {
	var out bytes.Buffer
	out.WriteByte('{')
	for i, key := range m.keys {
		if i > 0 {
			out.WriteByte(',')
		}
		writeJSONString(&out, key)
		out.WriteByte(':')
		encoded, err := json.Marshal(m.values[i])
		if err != nil {
			return nil, err
		}
		out.Write(encoded)
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

func (d *msgpackDecoder) value(depth int) (any, error) {
	if depth > 512 {
		return nil, errors.New("msgpack: nesting too deep")
	}
	head, err := d.take(1)
	if err != nil {
		return nil, err
	}
	b := head[0]
	switch {
	case b <= 0x7f:
		return int64(b), nil
	case b >= 0xe0:
		return int64(int8(b)), nil
	case b&0xe0 == 0xa0:
		return d.str(int(b & 0x1f))
	case b&0xf0 == 0x90:
		return d.array(int(b&0x0f), depth)
	case b&0xf0 == 0x80:
		return d.mapping(int(b&0x0f), depth)
	}
	switch b {
	case 0xc0:
		return nil, nil
	case 0xc2:
		return false, nil
	case 0xc3:
		return true, nil
	case 0xc4, 0xc5, 0xc6:
		n, err := d.uint(1 << (b - 0xc4))
		if err != nil {
			return nil, err
		}
		raw, err := d.take(int(n))
		if err != nil {
			return nil, err
		}
		return base64.StdEncoding.EncodeToString(raw), nil
	case 0xc7, 0xc8, 0xc9:
		n, err := d.uint(1 << (b - 0xc7))
		if err != nil {
			return nil, err
		}
		return d.ext(int(n))
	case 0xca:
		bits, err := d.uint(4)
		if err != nil {
			return nil, err
		}
		return jsonFloat(float64(math.Float32frombits(uint32(bits)))), nil
	case 0xcb:
		bits, err := d.uint(8)
		if err != nil {
			return nil, err
		}
		return jsonFloat(math.Float64frombits(bits)), nil
	case 0xcc, 0xcd, 0xce, 0xcf:
		value, err := d.uint(1 << (b - 0xcc))
		return value, err
	case 0xd0:
		value, err := d.uint(1)
		return int64(int8(value)), err
	case 0xd1:
		value, err := d.uint(2)
		return int64(int16(value)), err
	case 0xd2:
		value, err := d.uint(4)
		return int64(int32(value)), err
	case 0xd3:
		value, err := d.uint(8)
		return int64(value), err
	case 0xd4, 0xd5, 0xd6, 0xd7, 0xd8:
		return d.ext(1 << (b - 0xd4))
	case 0xd9, 0xda, 0xdb:
		n, err := d.uint(1 << (b - 0xd9))
		if err != nil {
			return nil, err
		}
		return d.str(int(n))
	case 0xdc, 0xdd:
		n, err := d.uint(2 << (b - 0xdc))
		if err != nil {
			return nil, err
		}
		return d.array(int(n), depth)
	case 0xde, 0xdf:
		n, err := d.uint(2 << (b - 0xde))
		if err != nil {
			return nil, err
		}
		return d.mapping(int(n), depth)
	}
	return nil, fmt.Errorf("msgpack: invalid type byte 0x%02x", b)
}

// jsonFloat keeps NaN/Inf representable in JSON (as strings).
func jsonFloat(value float64) any {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return strconv.FormatFloat(value, 'g', -1, 64)
	}
	return value
}

func (d *msgpackDecoder) str(n int) (any, error) {
	raw, err := d.take(n)
	if err != nil {
		return nil, err
	}
	return string(raw), nil
}

func (d *msgpackDecoder) ext(n int) (any, error) {
	kind, err := d.take(1)
	if err != nil {
		return nil, err
	}
	raw, err := d.take(n)
	if err != nil {
		return nil, err
	}
	return map[string]any{"type": int8(kind[0]), "data": base64.StdEncoding.EncodeToString(raw)}, nil
}

func (d *msgpackDecoder) array(n, depth int) (any, error) {
	if n > len(d.data)-d.pos {
		return nil, errMsgpackShort
	}
	items := make([]any, 0, n)
	for i := 0; i < n; i++ {
		item, err := d.value(depth + 1)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, nil
}

func (d *msgpackDecoder) mapping(n, depth int) (any, error) {
	if n > len(d.data)-d.pos {
		return nil, errMsgpackShort
	}
	out := orderedMap{}
	for i := 0; i < n; i++ {
		key, err := d.value(depth + 1)
		if err != nil {
			return nil, err
		}
		value, err := d.value(depth + 1)
		if err != nil {
			return nil, err
		}
		keyText, ok := key.(string)
		if !ok {
			encoded, _ := json.Marshal(key)
			keyText = string(encoded)
		}
		out.keys = append(out.keys, keyText)
		out.values = append(out.values, value)
	}
	return out, nil
}

// --- __consumer_offsets ---

func consumerOffsetsVersion(data []byte) (int16, error) {
	if len(data) < 2 {
		return 0, errors.New("consumer offsets record is too short")
	}
	return int16(binary.BigEndian.Uint16(data)), nil
}

func marshalCompact(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

func consumerOffsetsKeyJSON(data []byte) ([]byte, error) {
	version, err := consumerOffsetsVersion(data)
	if err != nil {
		return nil, err
	}
	switch version {
	case 0, 1:
		var key kmsg.OffsetCommitKey
		if err := key.ReadFrom(data); err != nil {
			return nil, err
		}
		return marshalCompact(orderedMap{keys: []string{"group", "topic", "partition"}, values: []any{key.Group, key.Topic, key.Partition}})
	case 2:
		var key kmsg.GroupMetadataKey
		if err := key.ReadFrom(data); err != nil {
			return nil, err
		}
		return marshalCompact(orderedMap{keys: []string{"group"}, values: []any{key.Group}})
	}
	return nil, fmt.Errorf("unknown consumer offsets key version %d", version)
}

// consumerOffsetsValueJSON decodes a commit or group-metadata value. The key
// tells which one it is; without a recognizable key it tries group metadata
// first, then commit, like kafbat.
func consumerOffsetsValueJSON(data, key []byte) ([]byte, error) {
	keyVersion, keyErr := consumerOffsetsVersion(key)
	if keyErr == nil && (keyVersion == 0 || keyVersion == 1) {
		return offsetCommitValueJSON(data)
	}
	if keyErr == nil && keyVersion == 2 {
		return groupMetadataValueJSON(data)
	}
	if out, err := groupMetadataValueJSON(data); err == nil {
		return out, nil
	}
	return offsetCommitValueJSON(data)
}

func offsetCommitValueJSON(data []byte) ([]byte, error) {
	var value kmsg.OffsetCommitValue
	if err := value.ReadFrom(data); err != nil {
		return nil, err
	}
	out := orderedMap{keys: []string{"offset"}, values: []any{value.Offset}}
	if value.Version >= 3 {
		out.keys, out.values = append(out.keys, "leader_epoch"), append(out.values, value.LeaderEpoch)
	}
	out.keys, out.values = append(out.keys, "metadata", "commit_timestamp"), append(out.values, value.Metadata, value.CommitTimestamp)
	if value.Version == 1 {
		out.keys, out.values = append(out.keys, "expire_timestamp"), append(out.values, value.ExpireTimestamp)
	}
	return marshalCompact(out)
}

func groupMetadataValueJSON(data []byte) ([]byte, error) {
	var value kmsg.GroupMetadataValue
	if err := value.ReadFrom(data); err != nil {
		return nil, err
	}
	members := make([]any, 0, len(value.Members))
	for _, member := range value.Members {
		row := orderedMap{keys: []string{"member_id"}, values: []any{member.MemberID}}
		if value.Version >= 3 {
			row.keys, row.values = append(row.keys, "group_instance_id"), append(row.values, member.InstanceID)
		}
		row.keys = append(row.keys, "client_id", "client_host")
		row.values = append(row.values, member.ClientID, member.ClientHost)
		if value.Version >= 1 {
			row.keys, row.values = append(row.keys, "rebalance_timeout"), append(row.values, member.RebalanceTimeoutMillis)
		}
		row.keys = append(row.keys, "session_timeout", "subscription", "assignment")
		row.values = append(row.values, member.SessionTimeoutMillis, base64.StdEncoding.EncodeToString(member.Subscription), base64.StdEncoding.EncodeToString(member.Assignment))
		members = append(members, row)
	}
	out := orderedMap{
		keys:   []string{"protocol_type", "generation", "protocol", "leader"},
		values: []any{value.ProtocolType, value.Generation, value.Protocol, value.Leader},
	}
	if value.Version >= 2 {
		out.keys, out.values = append(out.keys, "current_state_timestamp"), append(out.values, value.CurrentStateTimestamp)
	}
	out.keys, out.values = append(out.keys, "members"), append(out.values, members)
	return marshalCompact(out)
}
