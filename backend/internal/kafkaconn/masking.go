package kafkaconn

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Data masking (kafbat DataMasking): per-connection rules from the
// data_masking connection setting, in kafbat's configuration shape:
//
//	[{"type":"MASK","fields":["email"],"topicValuesPattern":"orders.*"}]
//
// Rules apply to message keys/values of matching topics as soon as a record is
// read, before any filter (text, field, CEL) sees it, so filtering cannot be
// used to probe masked content. Every path that returns message content
// (consume, export, live stream, MCP digest) goes through the same scan loops.

const (
	maskTypeMask    = "MASK"
	maskTypeReplace = "REPLACE"
	maskTypeRemove  = "REMOVE"

	maskDefaultReplacement = "***DATA_MASKED***"
)

var maskDefaultChars = []string{"X", "x", "n", "-"}

// MaskingRule is one kafbat masking entry.
type MaskingRule struct {
	Type                    string   `json:"type"`
	Fields                  []string `json:"fields,omitempty"`
	FieldsNamePattern       string   `json:"fieldsNamePattern,omitempty"`
	MaskingCharsReplacement []string `json:"maskingCharsReplacement,omitempty"`
	Replacement             *string  `json:"replacement,omitempty"`
	TopicKeysPattern        string   `json:"topicKeysPattern,omitempty"`
	TopicValuesPattern      string   `json:"topicValuesPattern,omitempty"`
}

type compiledMask struct {
	policy        string
	fieldSelector func(string) bool
	chars         []string
	replacement   string
	topicKeys     *regexp.Regexp
	topicValues   *regexp.Regexp
}

// dataMasking is the compiled rule set of one connection (immutable).
type dataMasking struct {
	masks []compiledMask
}

// fullMatch compiles a Java-style Matcher.matches() pattern (whole string).
func fullMatch(pattern string) (*regexp.Regexp, error) {
	return regexp.Compile(`^(?:` + pattern + `)$`)
}

// parseDataMasking validates and compiles the data_masking setting. An invalid
// configuration is an error so a typo can't silently disable masking.
func parseDataMasking(raw string) ([]MaskingRule, *dataMasking, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil, nil
	}
	var rules []MaskingRule
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&rules); err != nil {
		return nil, nil, &InvalidParamsError{Msg: "data_masking must be a JSON array of masking rules: " + err.Error()}
	}
	compiled := &dataMasking{}
	for index, rule := range rules {
		fail := func(format string, args ...any) error {
			return &InvalidParamsError{Msg: fmt.Sprintf("data_masking[%d]: ", index) + fmt.Sprintf(format, args...)}
		}
		mask := compiledMask{policy: strings.ToUpper(strings.TrimSpace(rule.Type))}
		switch mask.policy {
		case maskTypeMask:
			mask.chars = maskDefaultChars
			if rule.MaskingCharsReplacement != nil {
				if len(rule.MaskingCharsReplacement) != 4 {
					return nil, nil, fail("maskingCharsReplacement must contain 4 elements")
				}
				mask.chars = rule.MaskingCharsReplacement
			}
		case maskTypeReplace:
			mask.replacement = maskDefaultReplacement
			if rule.Replacement != nil {
				mask.replacement = *rule.Replacement
			}
		case maskTypeRemove:
		default:
			return nil, nil, fail("type must be MASK, REPLACE or REMOVE")
		}
		if strings.TrimSpace(rule.TopicKeysPattern) == "" && strings.TrimSpace(rule.TopicValuesPattern) == "" {
			return nil, nil, fail("topicKeysPattern or topicValuesPattern (or both) should be set")
		}
		var err error
		if rule.TopicKeysPattern != "" {
			if mask.topicKeys, err = fullMatch(rule.TopicKeysPattern); err != nil {
				return nil, nil, fail("topicKeysPattern: %v", err)
			}
		}
		if rule.TopicValuesPattern != "" {
			if mask.topicValues, err = fullMatch(rule.TopicValuesPattern); err != nil {
				return nil, nil, fail("topicValuesPattern: %v", err)
			}
		}
		switch {
		case rule.FieldsNamePattern != "" && len(rule.Fields) > 0:
			return nil, nil, fail("use either fields or fieldsNamePattern, not both")
		case rule.FieldsNamePattern != "":
			pattern, err := fullMatch(rule.FieldsNamePattern)
			if err != nil {
				return nil, nil, fail("fieldsNamePattern: %v", err)
			}
			mask.fieldSelector = pattern.MatchString
		case len(rule.Fields) > 0:
			names := map[string]bool{}
			for _, name := range rule.Fields {
				names[name] = true
			}
			mask.fieldSelector = func(field string) bool { return names[field] }
		default:
			// No selector: every field is masked (kafbat semantics).
			mask.fieldSelector = func(string) bool { return true }
		}
		compiled.masks = append(compiled.masks, mask)
	}
	if len(compiled.masks) == 0 {
		return rules, nil, nil
	}
	return rules, compiled, nil
}

// topicMasker holds the masks that apply to one topic.
type topicMasker struct {
	key   []compiledMask
	value []compiledMask
}

// forTopic returns nil when nothing applies to topic.
func (m *dataMasking) forTopic(topic string) *topicMasker {
	if m == nil {
		return nil
	}
	out := &topicMasker{}
	for _, mask := range m.masks {
		if mask.topicKeys != nil && mask.topicKeys.MatchString(topic) {
			out.key = append(out.key, mask)
		}
		if mask.topicValues != nil && mask.topicValues.MatchString(topic) {
			out.value = append(out.value, mask)
		}
	}
	if len(out.key) == 0 && len(out.value) == 0 {
		return nil
	}
	return out
}

func (t *topicMasker) masksKey() bool   { return t != nil && len(t.key) > 0 }
func (t *topicMasker) masksValue() bool { return t != nil && len(t.value) > 0 }

// maskKey / maskValue keep nil (null key, tombstone) as nil.
func (t *topicMasker) maskKey(data []byte) []byte   { return applyMasks(t.key, data) }
func (t *topicMasker) maskValue(data []byte) []byte { return applyMasks(t.value, data) }

// applyMasks mirrors kafbat getMaskingFunction: a JSON object/array gets every
// mask in order; anything else gets only the first mask's string policy.
func applyMasks(masks []compiledMask, data []byte) []byte {
	if data == nil || len(masks) == 0 {
		return data
	}
	if node, ok := parseOrderedJSON(data); ok && (node.kind == jsonObject || node.kind == jsonArray) {
		for _, mask := range masks {
			node = mask.applyContainer(node)
		}
		var out bytes.Buffer
		node.write(&out)
		return out.Bytes()
	}
	return []byte(masks[0].applyString(textOf(data)))
}

func textOf(data []byte) string {
	if utf8.Valid(data) {
		return string(data)
	}
	return strings.ToValidUTF8(string(data), "\uFFFD")
}

func (m compiledMask) applyString(input string) string {
	switch m.policy {
	case maskTypeRemove:
		return "null"
	case maskTypeReplace:
		return m.replacement
	default:
		return m.maskChars(input)
	}
}

// maskChars replaces upper/lower/digit/other characters, keeping separators.
func (m compiledMask) maskChars(input string) string {
	var out strings.Builder
	out.Grow(len(input))
	for _, r := range input {
		switch {
		case unicode.In(r, unicode.Zs, unicode.Zl, unicode.Zp):
			out.WriteRune(r)
		case unicode.IsUpper(r):
			out.WriteString(m.chars[0])
		case unicode.IsLower(r):
			out.WriteString(m.chars[1])
		case unicode.Is(unicode.Nd, r):
			out.WriteString(m.chars[2])
		default:
			out.WriteString(m.chars[3])
		}
	}
	return out.String()
}

func (m compiledMask) applyContainer(node *jsonNode) *jsonNode {
	switch node.kind {
	case jsonObject:
		out := &jsonNode{kind: jsonObject}
		for i, key := range node.keys {
			child := node.values[i]
			if m.fieldSelector(key) {
				if m.policy == maskTypeRemove {
					continue
				}
				out.keys = append(out.keys, key)
				out.values = append(out.values, m.replaceAll(child))
				continue
			}
			out.keys = append(out.keys, key)
			out.values = append(out.values, m.applyContainer(child))
		}
		return out
	case jsonArray:
		out := &jsonNode{kind: jsonArray}
		for _, child := range node.values {
			out.values = append(out.values, m.applyContainer(child))
		}
		return out
	default:
		return node
	}
}

// replaceAll masks/replaces every scalar under a selected field.
func (m compiledMask) replaceAll(node *jsonNode) *jsonNode {
	switch node.kind {
	case jsonObject, jsonArray:
		out := &jsonNode{kind: node.kind, keys: node.keys}
		for _, child := range node.values {
			out.values = append(out.values, m.replaceAll(child))
		}
		return out
	default:
		text := m.replacement
		if m.policy == maskTypeMask {
			text = m.maskChars(node.text())
		}
		return &jsonNode{kind: jsonScalar, scalar: text}
	}
}

// --- order-preserving JSON tree (kafbat returns fields in source order) ---

const (
	jsonScalar = iota
	jsonObject
	jsonArray
)

type jsonNode struct {
	kind   int
	keys   []string
	values []*jsonNode
	scalar any // string, json.Number, bool or nil
}

// text mirrors Jackson JsonNode.asText for scalars.
func (n *jsonNode) text() string {
	switch v := n.scalar.(type) {
	case nil:
		return "null"
	case string:
		return v
	case json.Number:
		return v.String()
	case bool:
		if v {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(v)
	}
}

func parseOrderedJSON(data []byte) (*jsonNode, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	node, err := readJSONNode(decoder)
	if err != nil {
		return nil, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, false
	}
	return node, true
}

func readJSONNode(decoder *json.Decoder) (*jsonNode, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			node := &jsonNode{kind: jsonObject}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, fmt.Errorf("object key is not a string")
				}
				child, err := readJSONNode(decoder)
				if err != nil {
					return nil, err
				}
				node.keys = append(node.keys, key)
				node.values = append(node.values, child)
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			return node, nil
		case '[':
			node := &jsonNode{kind: jsonArray}
			for decoder.More() {
				child, err := readJSONNode(decoder)
				if err != nil {
					return nil, err
				}
				node.values = append(node.values, child)
			}
			if _, err := decoder.Token(); err != nil {
				return nil, err
			}
			return node, nil
		}
		return nil, fmt.Errorf("unexpected delimiter %v", value)
	default:
		return &jsonNode{kind: jsonScalar, scalar: value}, nil
	}
}

func (n *jsonNode) write(out *bytes.Buffer) {
	switch n.kind {
	case jsonObject:
		out.WriteByte('{')
		for i, key := range n.keys {
			if i > 0 {
				out.WriteByte(',')
			}
			writeJSONString(out, key)
			out.WriteByte(':')
			n.values[i].write(out)
		}
		out.WriteByte('}')
	case jsonArray:
		out.WriteByte('[')
		for i, child := range n.values {
			if i > 0 {
				out.WriteByte(',')
			}
			child.write(out)
		}
		out.WriteByte(']')
	default:
		switch v := n.scalar.(type) {
		case nil:
			out.WriteString("null")
		case string:
			writeJSONString(out, v)
		case json.Number:
			out.WriteString(v.String())
		case bool:
			if v {
				out.WriteString("true")
			} else {
				out.WriteString("false")
			}
		}
	}
}

func writeJSONString(out *bytes.Buffer, value string) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(value)
	out.Write(bytes.TrimSuffix(encoded.Bytes(), []byte("\n")))
}
