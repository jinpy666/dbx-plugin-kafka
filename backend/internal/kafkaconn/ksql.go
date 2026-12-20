package kafkaconn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// ksqlDB support mirrors kafbat's KsqlApiClient: statements go to POST /ksql,
// SELECT / PRINT go to POST /query (a streamed JSON array that a push query
// never finishes, so it is cut at maxRows / timeout), and every response is
// turned into header + columnNames + values tables.

var ksqlSpec = httpServiceSpec{"ksqlDB", "ksqldb_servers", "ksqldb_credentials", "server", "servers"}

const (
	ksqlStatementLimit  = 64 << 10
	ksqlDefaultRows     = 100
	ksqlMaxRows         = 1000
	ksqlDefaultTimeout  = 15 * time.Second
	ksqlMaxTimeout      = 120 * time.Second
	ksqlErrorTextLimit  = 2048
	ksqlPropertiesLimit = 64
)

type KsqlRequest struct {
	ConnectionID      string         `json:"connectionId"`
	Server            string         `json:"server"`
	Ksql              string         `json:"ksql"`
	StreamsProperties map[string]any `json:"streamsProperties"`
	MaxRows           int            `json:"maxRows"`
	TimeoutMs         int            `json:"timeoutMs"`
	ConfirmTarget     string         `json:"confirmTarget"`
}

// KsqlTable is kafbat's KsqlResponseTable.
type KsqlTable struct {
	Header      string   `json:"header"`
	ColumnNames []string `json:"columnNames"`
	Values      [][]any  `json:"values"`
	Error       bool     `json:"error,omitempty"`
}

type KsqlExecuteResult struct {
	Kind       string      `json:"kind"`
	Statement  string      `json:"statement"`
	Tables     []KsqlTable `json:"tables"`
	Truncated  bool        `json:"truncated"`
	DurationMs int64       `json:"durationMs"`
}

// KsqlSource is kafbat's KsqlStreamDescription / KsqlTableDescription.
type KsqlSource struct {
	Name        string `json:"name"`
	Topic       string `json:"topic"`
	KeyFormat   string `json:"keyFormat"`
	ValueFormat string `json:"valueFormat"`
	IsWindowed  bool   `json:"isWindowed,omitempty"`
}

func parseKsqlSettings(raw, rawSecrets string) ([]ConnectCluster, map[string]ConnectCredentials, error) {
	return parseHTTPServiceSettings(ksqlSpec, raw, rawSecrets)
}

// ksqlStatement is one classified statement.
type ksqlStatement struct {
	text    string
	keyword string // first keyword, upper case
	query   bool   // SELECT / PRINT → /query
	write   bool
	destroy bool   // DROP / TERMINATE: delete gate + confirm
	target  string // DROP / TERMINATE object name as written (backticks removed)
}

var ksqlReadKeywords = map[string]bool{
	"SHOW": true, "LIST": true, "DESCRIBE": true, "EXPLAIN": true, "ASSERT": true,
}

// ksqlTokens splits a statement into words, skipping comments and keeping
// quoted strings / backtick identifiers whole. It also reports how many
// top-level statements the text holds.
func ksqlTokens(text string) ([]string, int, error) {
	tokens := []string{}
	statements := 0
	pending := false
	runes := []rune(text)
	for i := 0; i < len(runes); {
		r := runes[i]
		switch {
		case unicode.IsSpace(r):
			i++
		case r == '-' && i+1 < len(runes) && runes[i+1] == '-':
			for i < len(runes) && runes[i] != '\n' {
				i++
			}
		case r == '/' && i+1 < len(runes) && runes[i+1] == '*':
			end := strings.Index(string(runes[i+2:]), "*/")
			if end < 0 {
				return nil, 0, &InvalidParamsError{Msg: "ksqlDB statement has an unterminated comment"}
			}
			i += 2 + utf8.RuneCountInString(string(runes[i+2:])[:end]) + 2
		case r == ';':
			if pending {
				statements++
				pending = false
			}
			i++
		case r == '\'' || r == '`' || r == '"':
			j := i + 1
			for ; j < len(runes); j++ {
				if runes[j] == r {
					if j+1 < len(runes) && runes[j+1] == r { // doubled quote escape
						j++
						continue
					}
					break
				}
			}
			if j >= len(runes) {
				return nil, 0, &InvalidParamsError{Msg: "ksqlDB statement has an unterminated quote"}
			}
			tokens = append(tokens, string(runes[i:j+1]))
			pending = true
			i = j + 1
		default:
			j := i
			for j < len(runes) && !unicode.IsSpace(runes[j]) && !strings.ContainsRune(";'`\"(),", runes[j]) {
				j++
			}
			if j == i {
				j = i + 1
			}
			tokens = append(tokens, string(runes[i:j]))
			pending = true
			i = j
		}
	}
	if pending {
		statements++
	}
	return tokens, statements, nil
}

func classifyKsql(text string) (ksqlStatement, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return ksqlStatement{}, &InvalidParamsError{Msg: "ksql statement is required"}
	}
	if len(text) > ksqlStatementLimit {
		return ksqlStatement{}, &InvalidParamsError{Msg: "ksql statement exceeds 64 KiB"}
	}
	tokens, count, err := ksqlTokens(text)
	if err != nil {
		return ksqlStatement{}, err
	}
	if count != 1 {
		// kafbat: "Only single statement supported".
		return ksqlStatement{}, &InvalidParamsError{Msg: "Run exactly one ksqlDB statement at a time"}
	}
	if !strings.HasSuffix(text, ";") {
		text += ";"
	}
	st := ksqlStatement{text: text, keyword: strings.ToUpper(tokens[0])}
	switch {
	case st.keyword == "SELECT" || st.keyword == "PRINT":
		st.query = true
	case ksqlReadKeywords[st.keyword]:
	case st.keyword == "DROP" || st.keyword == "TERMINATE":
		st.write, st.destroy = true, true
		st.target = ksqlDestroyTarget(tokens)
	default:
		// CREATE, INSERT, ALTER, PAUSE, RESUME, SET, DEFINE, ... change server state.
		st.write = true
	}
	return st, nil
}

// ksqlDestroyTarget returns the object a DROP / TERMINATE names:
// DROP STREAM|TABLE|TYPE|CONNECTOR [IF EXISTS] name, TERMINATE [QUERY] name|ALL.
func ksqlDestroyTarget(tokens []string) string {
	rest := tokens[1:]
	switch {
	case strings.EqualFold(tokens[0], "DROP"):
		if len(rest) > 0 && strings.EqualFold(rest[0], "SOURCE") {
			rest = rest[1:]
		}
		if len(rest) > 0 {
			rest = rest[1:] // STREAM / TABLE / TYPE / CONNECTOR
		}
		if len(rest) > 1 && strings.EqualFold(rest[0], "IF") && strings.EqualFold(rest[1], "EXISTS") {
			rest = rest[2:]
		}
	case strings.EqualFold(tokens[0], "TERMINATE"):
		// `TERMINATE QUERY <id>`：QUERY 只是可选修饰词，确认对象是后面的 id。
		// 此前取第一个词，确认对象成了恒定字符串 "QUERY"——确认门要求用户确认
		// 的是具体目标，恒定字符串等于没有门。`TERMINATE QUERY;` 后面没有别的
		// 词时 QUERY 就是对象本身，原样保留。
		if len(rest) > 1 && strings.EqualFold(rest[0], "QUERY") {
			rest = rest[1:]
		}
	}
	if len(rest) == 0 {
		return ""
	}
	return strings.Trim(rest[0], "`")
}

func ksqlServer(profile Profile, name string) (ConnectCluster, error) {
	for _, candidate := range profile.KsqlServers {
		if candidate.Name == name {
			return candidate, nil
		}
	}
	return ConnectCluster{}, &InvalidParamsError{Msg: "Unknown ksqlDB server for this connection"}
}

func (e *connEntry) ksqlClientFor(server ConnectCluster) (*connectClient, error) {
	client, err := newServiceClient(ksqlSpec.label, server, e.secrets.KsqlCredentials[server.Name])
	if err != nil {
		return nil, err
	}
	if e.target.Proxy != nil {
		dialer, dialErr := e.runtimeProxyDialer(nil)
		if dialErr != nil {
			client.http.CloseIdleConnections()
			return nil, errors.New("ksqlDB proxy route is invalid")
		}
		client.http.Transport.(*http.Transport).DialContext = dialer
	}
	// Push queries stream for as long as the caller allows; the per-call
	// context carries the deadline instead of the client-wide timeout.
	client.http.Timeout = 0
	return client, nil
}

// ksqlErrorText keeps only ksqlDB's own message: it is a SQL error the user
// needs, but cap it so a huge body cannot flood the UI.
func ksqlErrorText(raw []byte) string {
	var body struct {
		Message string `json:"message"`
	}
	text := ""
	if json.Unmarshal(raw, &body) == nil {
		text = strings.TrimSpace(body.Message)
	}
	if len(text) > ksqlErrorTextLimit {
		text = text[:ksqlErrorTextLimit] + "…"
	}
	return text
}

// ksqlPost sends a ksqlDB request. A 4xx with a ksqlDB error body becomes an
// error table (kafbat parseErrorResponse); other failures use the scrubbed
// errors of the shared client.
func (c *connectClient) ksqlPost(ctx context.Context, path string, body any) (*http.Response, *KsqlTable, error) {
	data, err := json.Marshal(body)
	if err != nil || len(data) > connectBodyLimit {
		return nil, nil, &InvalidParamsError{Msg: "ksqlDB request is invalid or too large"}
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.cluster.URL+path, bytes.NewReader(data))
	if err != nil {
		return nil, nil, errors.New("ksqlDB request could not be constructed")
	}
	req.Header.Set("Accept", "application/vnd.ksql.v1+json")
	req.Header.Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
	switch c.cluster.Auth {
	case "basic":
		req.SetBasicAuth(c.credentials.Username, c.credentials.Password)
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+c.credentials.BearerToken)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, errors.New("ksqlDB request cancelled or timed out")
		}
		return nil, nil, errors.New("ksqlDB connection failed; check network, TLS and endpoint settings")
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil, nil
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == 400 || resp.StatusCode == 404 && path != "/info" {
		if text := ksqlErrorText(raw); text != "" {
			return nil, &KsqlTable{Header: "Execution error", ColumnNames: []string{"message"}, Values: [][]any{{text}}, Error: true}, nil
		}
	}
	return nil, nil, &connectHTTPError{c.label, resp.StatusCode}
}

func (c *connectClient) ksqlInfo(ctx context.Context) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.cluster.URL+"/info", nil)
	if err != nil {
		return nil, errors.New("ksqlDB request could not be constructed")
	}
	req.Header.Set("Accept", "application/json")
	switch c.cluster.Auth {
	case "basic":
		req.SetBasicAuth(c.credentials.Username, c.credentials.Password)
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+c.credentials.BearerToken)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, errors.New("ksqlDB request cancelled or timed out")
		}
		return nil, errors.New("ksqlDB connection failed; check network, TLS and endpoint settings")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &connectHTTPError{c.label, resp.StatusCode}
	}
	var body struct {
		KsqlServerInfo struct {
			Version        string `json:"version"`
			KafkaClusterID string `json:"kafkaClusterId"`
			KsqlServiceID  string `json:"ksqlServiceId"`
			ServerStatus   string `json:"serverStatus"`
		} `json:"KsqlServerInfo"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, connectBodyLimit)).Decode(&body); err != nil {
		return nil, errors.New("ksqlDB returned invalid JSON")
	}
	info := body.KsqlServerInfo
	return map[string]any{"version": info.Version, "kafkaClusterId": info.KafkaClusterID, "ksqlServiceId": info.KsqlServiceID, "serverStatus": info.ServerStatus}, nil
}

// ksqlStatementRun posts to /ksql and parses the entity list.
func (c *connectClient) ksqlStatementRun(ctx context.Context, text string, props map[string]any) ([]KsqlTable, []map[string]any, error) {
	resp, errTable, err := c.ksqlPost(ctx, "/ksql", map[string]any{"ksql": text, "streamsProperties": props})
	if err != nil {
		return nil, nil, err
	}
	if errTable != nil {
		return []KsqlTable{*errTable}, nil, nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, connectBodyLimit+1))
	if err != nil || len(raw) > connectBodyLimit {
		return nil, nil, errors.New("ksqlDB response is unreadable or exceeds 4 MiB")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return []KsqlTable{ksqlSuccessTable()}, nil, nil
	}
	entities := []map[string]any{}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&entities); err != nil {
		return nil, nil, errors.New("ksqlDB returned invalid JSON")
	}
	tables := []KsqlTable{}
	for _, entity := range entities {
		tables = append(tables, ksqlEntityTables(entity)...)
	}
	if len(tables) == 0 {
		tables = append(tables, ksqlSuccessTable())
	}
	return tables, entities, nil
}

func ksqlSuccessTable() KsqlTable {
	return KsqlTable{Header: "Query Result", ColumnNames: []string{"Result"}, Values: [][]any{{"Success"}}}
}

// ksqlEntityTables follows kafbat ResponseParser.parseStatementResponse.
func ksqlEntityTables(entity map[string]any) []KsqlTable {
	kind, _ := entity["@type"].(string)
	object := func(header string, source any, fields ...string) []KsqlTable {
		m, _ := source.(map[string]any)
		return []KsqlTable{ksqlObjectTable(header, m, fields)}
	}
	array := func(header, field string) []KsqlTable {
		return []KsqlTable{ksqlArrayTable(header, entity[field])}
	}
	switch kind {
	case "currentStatus":
		status, _ := entity["commandStatus"].(map[string]any)
		return []KsqlTable{ksqlObjectTable("Status", status, []string{"status", "message"})}
	case "properties":
		tables := []KsqlTable{}
		for _, field := range []string{"properties", "overwrittenProperties"} {
			if list, ok := entity[field].([]any); ok && len(list) > 0 {
				tables = append(tables, ksqlArrayTable(field, list))
			}
		}
		return tables
	case "queries":
		return array("Queries", "queries")
	case "sourceDescription":
		return object("Source Description", entity["sourceDescription"])
	case "queryDescription":
		return object("Queries Description", entity["queryDescription"])
	case "topicDescription":
		return object("Topic Description", entity, "name", "kafkaTopic", "format", "schemaString")
	case "streams":
		return array("Streams", "streams")
	case "tables":
		return array("Tables", "tables")
	case "kafka_topics":
		return array("Topics", "topics")
	case "kafka_topics_extended":
		return array("Topics extended", "topics")
	case "executionPlan":
		return object("Execution plan", entity, "executionPlanText")
	case "source_descriptions":
		return array("Source descriptions", "sourceDescriptions")
	case "query_descriptions":
		return array("Queries", "queryDescriptions")
	case "describe_function":
		return object("Function description", entity, "name", "author", "version", "description", "functions", "path", "type")
	case "function_names":
		return array("Function Names", "functions")
	case "connector_info":
		return object("Connector Info", entity["info"])
	case "drop_connector":
		return object("Dropped connector", entity, "connectorName")
	case "connector_list":
		return array("Connectors", "connectors")
	case "connector_plugins_list":
		return array("Connector Plugins", "connectorPlugins")
	case "connector_description":
		return object("Connector Description", entity, "connectorClass", "status", "sources", "topics")
	default:
		return object("Ksql Response", entity)
	}
}

// ksqlObjectTable is kafbat DynamicParser.parseObject: one row, one column per
// field (all fields in key order when none are named).
func ksqlObjectTable(header string, m map[string]any, fields []string) KsqlTable {
	if len(fields) == 0 {
		fields = ksqlKeys(m)
	}
	row := make([]any, len(fields))
	for i, field := range fields {
		row[i] = m[field]
	}
	return KsqlTable{Header: header, ColumnNames: fields, Values: [][]any{row}}
}

// ksqlArrayTable is kafbat DynamicParser.parseArray: the union of object keys
// (first-seen order) as columns; scalars land in a single "value" column.
func ksqlArrayTable(header string, list any) KsqlTable {
	items, _ := list.([]any)
	columns := []string{}
	seen := map[string]bool{}
	for _, item := range items {
		if m, ok := item.(map[string]any); ok {
			for _, key := range ksqlKeys(m) {
				if !seen[key] {
					seen[key] = true
					columns = append(columns, key)
				}
			}
		}
	}
	values := [][]any{}
	if len(columns) == 0 {
		columns = []string{"value"}
		for _, item := range items {
			values = append(values, []any{item})
		}
		return KsqlTable{Header: header, ColumnNames: columns, Values: values}
	}
	for _, item := range items {
		m, _ := item.(map[string]any)
		row := make([]any, len(columns))
		for i, column := range columns {
			row[i] = m[column]
		}
		values = append(values, row)
	}
	return KsqlTable{Header: header, ColumnNames: columns, Values: values}
}

// parseKsqlSchemaColumns is kafbat parseSelectHeadersString: split
// "`A` STRING, `B` STRUCT<`X` INT, `Y` INT>" on top-level commas.
func parseKsqlSchemaColumns(schema string) []string {
	columns := []string{}
	nesting := 0
	quoted := false
	var current strings.Builder
	for _, ch := range schema {
		switch {
		case ch == '<':
			nesting++
		case ch == '>':
			nesting--
		case ch == '`':
			quoted = !quoted
		case ch == ' ' && current.Len() == 0:
			continue
		case ch == ',' && nesting == 0 && !quoted:
			columns = append(columns, current.String())
			current.Reset()
			continue
		}
		current.WriteRune(ch)
	}
	if current.Len() > 0 {
		columns = append(columns, current.String())
	}
	return columns
}

// ksqlQueryRun posts a SELECT / PRINT to /query and reads the streamed JSON
// array until it ends, maxRows rows arrive or the deadline passes.
func (c *connectClient) ksqlQueryRun(ctx context.Context, st ksqlStatement, props map[string]any, maxRows int) ([]KsqlTable, bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, errTable, err := c.ksqlPost(ctx, "/query", map[string]any{"ksql": st.text, "streamsProperties": props})
	if err != nil {
		return nil, false, err
	}
	if errTable != nil {
		return []KsqlTable{*errTable}, false, nil
	}
	defer resp.Body.Close()
	if st.keyword == "PRINT" {
		return ksqlReadPrint(ctx, resp.Body, maxRows)
	}
	result := KsqlTable{Header: "Row", ColumnNames: []string{}, Values: [][]any{}}
	tables := []KsqlTable{}
	truncated := false
	d := json.NewDecoder(io.LimitReader(resp.Body, 64<<20))
	d.UseNumber()
	if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
		if ctx.Err() != nil {
			return []KsqlTable{result}, true, nil
		}
		return nil, false, errors.New("ksqlDB returned an unexpected /query response")
	}
	for d.More() {
		var item struct {
			Header *struct {
				Schema string `json:"schema"`
			} `json:"header"`
			Row *struct {
				Columns []any `json:"columns"`
			} `json:"row"`
			ErrorMessage json.RawMessage `json:"errorMessage"`
		}
		if err := d.Decode(&item); err != nil {
			// Deadline or a cut-off array end: keep what arrived (kafbat
			// tolerates the same).
			truncated = ctx.Err() != nil || truncated
			break
		}
		switch {
		case item.Header != nil:
			result.ColumnNames = parseKsqlSchemaColumns(item.Header.Schema)
		case item.Row != nil:
			result.Values = append(result.Values, item.Row.Columns)
			if len(result.Values) >= maxRows {
				truncated = true
				cancel()
			}
		case len(item.ErrorMessage) > 0 && string(item.ErrorMessage) != "null":
			text := ksqlErrorText(item.ErrorMessage)
			if text == "" {
				text = strings.Trim(string(item.ErrorMessage), `"`)
			}
			tables = append(tables, KsqlTable{Header: "Execution error", ColumnNames: []string{"message"}, Values: [][]any{{text}}, Error: true})
		}
		if truncated {
			break
		}
	}
	return append([]KsqlTable{result}, tables...), truncated, nil
}

// ksqlReadPrint collects PRINT output, which is plain text lines, not JSON.
func ksqlReadPrint(ctx context.Context, body io.Reader, maxRows int) ([]KsqlTable, bool, error) {
	table := KsqlTable{Header: "Print", ColumnNames: []string{"record"}, Values: [][]any{}}
	data := make([]byte, 0, 4096)
	buf := make([]byte, 4096)
	truncated := false
	flush := func(line string) {
		line = strings.TrimSpace(strings.Trim(strings.TrimSpace(line), "[],"))
		if line != "" {
			table.Values = append(table.Values, []any{line})
		}
	}
	for len(table.Values) < maxRows {
		n, err := body.Read(buf)
		data = append(data, buf[:n]...)
		for {
			idx := bytes.IndexByte(data, '\n')
			if idx < 0 {
				break
			}
			flush(string(data[:idx]))
			data = data[idx+1:]
		}
		if len(data) > 1<<20 {
			data = data[:0]
		}
		if err != nil {
			if ctx.Err() != nil {
				truncated = true
			}
			break
		}
	}
	flush(string(data))
	if len(table.Values) >= maxRows {
		table.Values = table.Values[:maxRows]
		truncated = true
	}
	return []KsqlTable{table}, truncated, nil
}

func ksqlSources(entities []map[string]any, field string) []KsqlSource {
	out := []KsqlSource{}
	for _, entity := range entities {
		list, _ := entity[field].([]any)
		for _, item := range list {
			m, _ := item.(map[string]any)
			str := func(key string) string { v, _ := m[key].(string); return v }
			windowed, _ := m["isWindowed"].(bool)
			out = append(out, KsqlSource{Name: str("name"), Topic: str("topic"), KeyFormat: str("keyFormat"), ValueFormat: str("valueFormat"), IsWindowed: windowed})
		}
	}
	return out
}

func ksqlLimits(req KsqlRequest) (int, time.Duration, error) {
	rows := req.MaxRows
	if rows == 0 {
		rows = ksqlDefaultRows
	}
	if rows < 1 || rows > ksqlMaxRows {
		return 0, 0, &InvalidParamsError{Msg: "maxRows must be between 1 and 1000"}
	}
	timeout := ksqlDefaultTimeout
	if req.TimeoutMs != 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
	}
	if timeout < time.Second || timeout > ksqlMaxTimeout {
		return 0, 0, &InvalidParamsError{Msg: "timeoutMs must be between 1000 and 120000"}
	}
	if len(req.StreamsProperties) > ksqlPropertiesLimit {
		return 0, 0, &InvalidParamsError{Msg: "At most 64 streamsProperties are allowed"}
	}
	return rows, timeout, nil
}

// KsqlCall serves the kafka/ksql/* methods.
func (s *Service) KsqlCall(ctx context.Context, method string, req KsqlRequest) (result any, resultErr error) {
	entry := s.lookup(req.ConnectionID)
	if entry == nil {
		return nil, errors.New("Kafka connection is not active")
	}
	profile := entry.profile
	if method == "kafka/ksql/servers/list" {
		return map[string]any{"servers": profile.KsqlServers}, nil
	}
	server, err := ksqlServer(profile, req.Server)
	if err != nil {
		return nil, err
	}
	var st ksqlStatement
	maxRows, timeout := ksqlDefaultRows, ksqlDefaultTimeout
	if method == "kafka/ksql/execute" {
		if st, err = classifyKsql(req.Ksql); err != nil {
			return nil, err
		}
		if maxRows, timeout, err = ksqlLimits(req); err != nil {
			return nil, err
		}
		if st.write {
			denied := false
			defer func() {
				state := "success"
				if resultErr != nil {
					state = "error"
				} else if r, ok := result.(KsqlExecuteResult); ok && len(r.Tables) > 0 && r.Tables[0].Error {
					state = "error"
				}
				if denied {
					state = "blocked"
				}
				// The statement text can carry connector secrets: audit only
				// the verb and the server (plus the dropped object name).
				target := server.Name
				if st.target != "" {
					target += "/" + st.target
				}
				s.emitAudit(req.ConnectionID, "ksql/execute/"+strings.ToLower(st.keyword), target, state, "")
			}()
			if err := ensureWriteAllowed(profile, "ksql "+strings.ToLower(st.keyword)); err != nil {
				denied = true
				return nil, err
			}
			if st.destroy {
				if err := ensureDeleteAllowed(profile, "ksql "+strings.ToLower(st.keyword)); err != nil {
					denied = true
					return nil, err
				}
				if st.target == "" || req.ConfirmTarget != st.target {
					// 确认门拒绝属于策略拒绝：与 topics/delete、topics/recreate 的
					// confirmTopic 不匹配同口径（审计 denied），不算执行错误。
					denied = true
					return nil, &InvalidParamsError{Msg: "confirmTarget must exactly match the object named by " + st.keyword}
				}
			}
		}
	}
	client, err := entry.ksqlClientFor(server)
	if err != nil {
		return nil, err
	}
	defer client.http.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	switch method {
	case "kafka/ksql/info":
		return client.ksqlInfo(ctx)
	case "kafka/ksql/streams/list", "kafka/ksql/tables/list":
		field, statement := "streams", "LIST STREAMS;"
		if method == "kafka/ksql/tables/list" {
			field, statement = "tables", "LIST TABLES;"
		}
		tables, entities, err := client.ksqlStatementRun(ctx, statement, nil)
		if err != nil {
			return nil, err
		}
		if len(tables) == 1 && tables[0].Error {
			return nil, errors.New("ksqlDB: " + ksqlFirstText(tables[0]))
		}
		return map[string]any{field: ksqlSources(entities, field)}, nil
	case "kafka/ksql/execute":
		started := time.Now()
		var tables []KsqlTable
		truncated := false
		kind := "statement"
		if st.query {
			kind = "query"
			tables, truncated, err = client.ksqlQueryRun(ctx, st, req.StreamsProperties, maxRows)
		} else {
			tables, _, err = client.ksqlStatementRun(ctx, st.text, req.StreamsProperties)
		}
		if err != nil {
			return nil, err
		}
		return KsqlExecuteResult{Kind: kind, Statement: st.keyword, Tables: tables, Truncated: truncated, DurationMs: time.Since(started).Milliseconds()}, nil
	}
	return nil, &InvalidParamsError{Msg: "Unknown ksqlDB method"}
}

// ksqlKeys orders columns: name-like keys first, then alphabetical, with the
// "@type" / "warnings" bookkeeping fields dropped.
func ksqlKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		if key != "@type" && key != "warnings" {
			keys = append(keys, key)
		}
	}
	rank := func(key string) int {
		switch key {
		case "name", "id", "queryString", "statementText":
			return 0
		}
		return 1
	}
	sort.Slice(keys, func(i, j int) bool {
		if rank(keys[i]) != rank(keys[j]) {
			return rank(keys[i]) < rank(keys[j])
		}
		return keys[i] < keys[j]
	})
	return keys
}

func ksqlFirstText(table KsqlTable) string {
	if len(table.Values) > 0 && len(table.Values[0]) > 0 {
		if text, ok := table.Values[0][0].(string); ok {
			return text
		}
	}
	return "request failed"
}
