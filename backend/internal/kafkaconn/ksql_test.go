package kafkaconn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"io.dbx.kafka.plugin/internal/lifecycle"
)

func TestClassifyKsql(t *testing.T) {
	cases := []struct {
		in                    string
		query, write, destroy bool
		target                string
	}{
		{"SELECT * FROM s EMIT CHANGES", true, false, false, ""},
		{"  print 'orders' FROM BEGINNING;", true, false, false, ""},
		{"SHOW STREAMS;", false, false, false, ""},
		{"-- note; with semicolon\nLIST TABLES;", false, false, false, ""},
		{"DESCRIBE s EXTENDED;", false, false, false, ""},
		{"CREATE STREAM s (id INT) WITH (kafka_topic='a;b', value_format='JSON');", false, true, false, ""},
		{"INSERT INTO s VALUES (1);", false, true, false, ""},
		{"DROP STREAM IF EXISTS `My_S` DELETE TOPIC;", false, true, true, "My_S"},
		{"drop table t;", false, true, true, "t"},
		{"DROP TABLE IF EXISTS t DELETE TOPIC;", false, true, true, "t"},
		{"DROP CONNECTOR c1;", false, true, true, "c1"},
		{"DROP CONNECTOR IF EXISTS c1;", false, true, true, "c1"},
		{"DROP TYPE t;", false, true, true, "t"},
		{"DROP STREAM;", false, true, true, ""}, // 没有对象名 → 确认门必然拒绝
		{"TERMINATE CTAS_X_1;", false, true, true, "CTAS_X_1"},
		{"TERMINATE ALL;", false, true, true, "ALL"},
		// 0.1.61 补测回归：QUERY 是可选修饰词，确认对象是后面的 id，不是恒定字符串。
		{"TERMINATE QUERY CTAS_X_1;", false, true, true, "CTAS_X_1"},
		{"terminate query `CTAS_X_1`;", false, true, true, "CTAS_X_1"},
		{"TERMINATE QUERY ALL;", false, true, true, "ALL"},
		{"TERMINATE QUERY;", false, true, true, "QUERY"}, // 后面没有别的词：QUERY 就是对象
		{"TERMINATE;", false, true, true, ""},
	}
	for _, c := range cases {
		st, err := classifyKsql(c.in)
		if err != nil {
			t.Fatalf("%q: %v", c.in, err)
		}
		if st.query != c.query || st.write != c.write || st.destroy != c.destroy || st.target != c.target {
			t.Fatalf("%q => %+v", c.in, st)
		}
		if !strings.HasSuffix(st.text, ";") {
			t.Fatalf("%q not terminated: %q", c.in, st.text)
		}
	}
	for _, bad := range []string{"", "  ;  ", "SHOW STREAMS; SHOW TABLES;", "SELECT 'oops", "/* open"} {
		var invalid *InvalidParamsError
		if _, err := classifyKsql(bad); !errors.As(err, &invalid) {
			t.Fatalf("%q: want InvalidParamsError, got %v", bad, err)
		}
	}
}

func TestParseKsqlSchemaColumns(t *testing.T) {
	got := parseKsqlSchemaColumns("`ID` STRING KEY, `S` STRUCT<`A` INT, `B` STRING>, `X,Y` INT")
	want := []string{"`ID` STRING KEY", "`S` STRUCT<`A` INT, `B` STRING>", "`X,Y` INT"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q", got)
	}
}

func TestParseKsqlSettings(t *testing.T) {
	servers, creds, err := parseKsqlSettings(`[{"name":"k1","url":"http://ksql:8088/","auth":"basic"}]`, `{"k1":{"username":"u","password":"p"}}`)
	if err != nil || len(servers) != 1 || servers[0].URL != "http://ksql:8088" || creds["k1"].Username != "u" {
		t.Fatalf("servers=%+v creds=%+v err=%v", servers, creds, err)
	}
	_, _, err = parseKsqlSettings(`[{"name":"k1","url":"http://ksql:8088","auth":"basic"}]`, ``)
	if err == nil || !strings.Contains(err.Error(), "ksqldb_credentials") {
		t.Fatalf("err=%v", err)
	}
	if _, _, err = parseKsqlSettings(`{}`, ``); err == nil || !strings.Contains(err.Error(), "ksqldb_servers") {
		t.Fatalf("err=%v", err)
	}
}

type ksqlFake struct {
	requests []map[string]any
	paths    []string
}

func (f *ksqlFake) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.paths = append(f.paths, r.URL.Path)
		if r.URL.Path == "/info" {
			fmt.Fprint(w, `{"KsqlServerInfo":{"version":"0.29.0","kafkaClusterId":"kc","ksqlServiceId":"svc_","serverStatus":"RUNNING"}}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(401)
			return
		}
		body := map[string]any{}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		f.requests = append(f.requests, body)
		statement, _ := body["ksql"].(string)
		switch {
		case r.URL.Path == "/ksql" && statement == "LIST STREAMS;":
			fmt.Fprint(w, `[{"@type":"streams","statementText":"LIST STREAMS;","streams":[{"type":"STREAM","name":"ORDERS","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON","isWindowed":false}],"warnings":[]}]`)
		case r.URL.Path == "/ksql" && statement == "LIST TABLES;":
			fmt.Fprint(w, `[{"@type":"tables","tables":[{"type":"TABLE","name":"TOTALS","topic":"TOTALS","keyFormat":"KAFKA","valueFormat":"JSON","isWindowed":true}]}]`)
		case r.URL.Path == "/ksql" && strings.HasPrefix(statement, "CREATE"):
			fmt.Fprint(w, `[{"@type":"currentStatus","statementText":"x","commandId":"stream/S/create","commandStatus":{"status":"SUCCESS","message":"Stream created","queryId":null},"commandSequenceNumber":2}]`)
		case r.URL.Path == "/ksql" && strings.HasPrefix(statement, "DROP"):
			fmt.Fprint(w, `[{"@type":"currentStatus","commandStatus":{"status":"SUCCESS","message":"Source S dropped"}}]`)
		case r.URL.Path == "/ksql" && strings.HasPrefix(statement, "TERMINATE"):
			fmt.Fprint(w, `[]`)
		case r.URL.Path == "/ksql" && strings.HasPrefix(statement, "BAD"):
			w.WriteHeader(400)
			fmt.Fprint(w, `{"@type":"statement_error","error_code":40001,"message":"line 1:1: Syntax Error"}`)
		case r.URL.Path == "/query" && strings.Contains(statement, "EMIT CHANGES"):
			// Push query: never ends on its own.
			fmt.Fprint(w, `[{"header":{"queryId":"q1","schema":"`+"`ID` INTEGER, `NAME` STRING"+`"}},`)
			for i := 0; i < 10; i++ {
				fmt.Fprintf(w, `{"row":{"columns":[%d,"n%d"]}},`+"\n", i, i)
			}
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case r.URL.Path == "/query":
			fmt.Fprint(w, `[{"header":{"queryId":"q2","schema":"`+"`ID` INTEGER"+`"}},{"row":{"columns":[7]}},{"finalMessage":"Query Completed"}]`)
		default:
			w.WriteHeader(404)
		}
	})
}

func newKsqlTestService(t *testing.T, url string, extra map[string]any) *Service {
	t.Helper()
	s := NewService()
	t.Cleanup(s.CloseAll)
	servers, _ := json.Marshal([]ConnectCluster{{Name: "k1", URL: url, Auth: "bearer"}})
	config := map[string]any{"bootstrap_servers": "localhost:9092", "ksqldb_servers": string(servers)}
	for k, v := range extra {
		config[k] = v
	}
	if err := s.Connect(&lifecycle.Params{
		Connection: lifecycle.Connection{ID: "test", ExternalConfig: config, Secrets: map[string]any{"ksqldb_credentials": `{"k1":{"bearerToken":"tok"}}`}},
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestKsqlCallReadsAndQueries(t *testing.T) {
	fake := &ksqlFake{}
	server := httptest.NewServer(fake.handler(t))
	defer server.Close()
	s := newKsqlTestService(t, server.URL, map[string]any{"read_only": true})
	ctx := context.Background()

	list, err := s.KsqlCall(ctx, "kafka/ksql/servers/list", KsqlRequest{ConnectionID: "test"})
	if err != nil || len(list.(map[string]any)["servers"].([]ConnectCluster)) != 1 {
		t.Fatalf("list=%v err=%v", list, err)
	}
	info, err := s.KsqlCall(ctx, "kafka/ksql/info", KsqlRequest{ConnectionID: "test", Server: "k1"})
	if err != nil || info.(map[string]any)["version"] != "0.29.0" {
		t.Fatalf("info=%v err=%v", info, err)
	}
	streams, err := s.KsqlCall(ctx, "kafka/ksql/streams/list", KsqlRequest{ConnectionID: "test", Server: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := streams.(map[string]any)["streams"].([]KsqlSource); len(got) != 1 || got[0] != (KsqlSource{Name: "ORDERS", Topic: "orders", KeyFormat: "KAFKA", ValueFormat: "JSON"}) {
		t.Fatalf("streams=%+v", got)
	}
	tables, err := s.KsqlCall(ctx, "kafka/ksql/tables/list", KsqlRequest{ConnectionID: "test", Server: "k1"})
	if err != nil || !tables.(map[string]any)["tables"].([]KsqlSource)[0].IsWindowed {
		t.Fatalf("tables=%+v err=%v", tables, err)
	}

	// Pull query finishes on its own.
	res, err := s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "SELECT * FROM T WHERE ID=7"})
	if err != nil {
		t.Fatal(err)
	}
	pull := res.(KsqlExecuteResult)
	if pull.Kind != "query" || pull.Truncated || len(pull.Tables) != 1 || !reflect.DeepEqual(pull.Tables[0].ColumnNames, []string{"`ID` INTEGER"}) || len(pull.Tables[0].Values) != 1 {
		t.Fatalf("pull=%+v", pull)
	}

	// Push query is cut at maxRows without waiting for the timeout.
	started := time.Now()
	res, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "SELECT * FROM S EMIT CHANGES;", MaxRows: 3, TimeoutMs: 10000, StreamsProperties: map[string]any{"auto.offset.reset": "earliest"}})
	if err != nil {
		t.Fatal(err)
	}
	push := res.(KsqlExecuteResult)
	if !push.Truncated || len(push.Tables[0].Values) != 3 || time.Since(started) > 5*time.Second {
		t.Fatalf("push=%+v", push)
	}
	if props := fake.requests[len(fake.requests)-1]["streamsProperties"].(map[string]any); props["auto.offset.reset"] != "earliest" {
		t.Fatalf("props=%v", props)
	}

	// Push query with fewer rows than maxRows ends at the deadline.
	res, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "SELECT * FROM S EMIT CHANGES;", MaxRows: 50, TimeoutMs: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if push = res.(KsqlExecuteResult); !push.Truncated || len(push.Tables[0].Values) != 10 {
		t.Fatalf("deadline push=%+v", push)
	}

	// Read-only profile: CREATE is blocked before any request.
	before := len(fake.requests)
	if _, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "CREATE STREAM S (ID INT) WITH (KAFKA_TOPIC='s', VALUE_FORMAT='JSON', PARTITIONS=1);"}); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("err=%v", err)
	}
	if len(fake.requests) != before {
		t.Fatal("blocked write reached ksqlDB")
	}
	if _, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "nope", Ksql: "SHOW STREAMS;"}); err == nil {
		t.Fatal("unknown server accepted")
	}
	if _, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "SHOW STREAMS;", MaxRows: 5000}); err == nil {
		t.Fatal("maxRows over limit accepted")
	}
}

func TestKsqlCallWritesAreGatedAndAudited(t *testing.T) {
	fake := &ksqlFake{}
	server := httptest.NewServer(fake.handler(t))
	defer server.Close()
	s := newKsqlTestService(t, server.URL, map[string]any{"read_only": false})
	ctx := context.Background()

	res, err := s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "CREATE STREAM S (ID INT) WITH (KAFKA_TOPIC='s', VALUE_FORMAT='JSON');"})
	if err != nil {
		t.Fatal(err)
	}
	status := res.(KsqlExecuteResult).Tables[0]
	if status.Header != "Status" || !reflect.DeepEqual(status.ColumnNames, []string{"status", "message"}) || status.Values[0][0] != "SUCCESS" {
		t.Fatalf("status=%+v", status)
	}

	// Syntax errors come back as an error table, not an RPC failure.
	res, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "BAD STATEMENT;"})
	if err != nil {
		t.Fatal(err)
	}
	if table := res.(KsqlExecuteResult).Tables[0]; !table.Error || table.Values[0][0] != "line 1:1: Syntax Error" {
		t.Fatalf("table=%+v", table)
	}

	// DROP needs allow_delete.
	if _, err = s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "DROP STREAM S;", ConfirmTarget: "S"}); err == nil || !strings.Contains(err.Error(), "delete") {
		t.Fatalf("err=%v", err)
	}
	s2 := newKsqlTestService(t, server.URL, map[string]any{"read_only": false, "allow_delete": true})
	var invalid *InvalidParamsError
	if _, err = s2.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "DROP STREAM S;", ConfirmTarget: "s"}); !errors.As(err, &invalid) {
		t.Fatalf("mismatched confirm: %v", err)
	}
	if _, err = s2.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: "DROP STREAM S;", ConfirmTarget: "S"}); err != nil {
		t.Fatal(err)
	}
}

// 0.1.61 补测回归：`TERMINATE QUERY <id>;` 的确认对象是 <id>（传恒定字符串
// "QUERY" 必须被拒）；确认门不匹配的审计口径与 topics/delete 一致（denied，
// 即领域层 blocked），不记执行错误。
func TestKsqlTerminateConfirmTargetAndDeniedAudit(t *testing.T) {
	fake := &ksqlFake{}
	server := httptest.NewServer(fake.handler(t))
	defer server.Close()
	s := newKsqlTestService(t, server.URL, map[string]any{"read_only": false, "allow_delete": true})
	var audits []AuditRecord
	s.Audit = func(r AuditRecord) { audits = append(audits, r) }
	last := func() AuditRecord { return audits[len(audits)-1] }
	ctx := context.Background()
	execute := func(statement, confirm string) error {
		_, err := s.KsqlCall(ctx, "kafka/ksql/execute", KsqlRequest{ConnectionID: "test", Server: "k1", Ksql: statement, ConfirmTarget: confirm})
		return err
	}
	wantDenied := func(action, target string) {
		t.Helper()
		if last().Action != action || last().Result != "blocked" || last().Target != target {
			t.Fatalf("audit = %+v, want %s %s blocked", last(), action, target)
		}
	}

	for _, confirm := range []string{"QUERY", "CTAS_X", "", "ALL"} {
		reached := len(fake.requests)
		var invalid *InvalidParamsError
		if err := execute("TERMINATE QUERY CTAS_X_1;", confirm); !errors.As(err, &invalid) {
			t.Fatalf("confirmTarget %q accepted: %v", confirm, err)
		}
		if len(fake.requests) != reached {
			t.Fatalf("unconfirmed TERMINATE (confirmTarget %q) reached ksqlDB", confirm)
		}
		wantDenied("ksql/execute/terminate", "k1/CTAS_X_1")
	}
	// 点名具体 id 才放行；语句原文透传，审计只记动词 + 对象。
	if err := execute("TERMINATE QUERY CTAS_X_1;", "CTAS_X_1"); err != nil {
		t.Fatal(err)
	}
	if got := fake.requests[len(fake.requests)-1]["ksql"]; got != "TERMINATE QUERY CTAS_X_1;" {
		t.Fatalf("statement sent to ksqlDB = %v", got)
	}
	if last().Action != "ksql/execute/terminate" || last().Result != "success" || last().Target != "k1/CTAS_X_1" || last().Detail != "" {
		t.Fatalf("audit = %+v", last())
	}

	// DROP 同口径：不匹配 → blocked；审计 target 带被点名的对象。
	reached := len(fake.requests)
	if err := execute("DROP STREAM ORDERS DELETE TOPIC;", "OTHER"); err == nil {
		t.Fatal("mismatched DROP confirm accepted")
	}
	wantDenied("ksql/execute/drop", "k1/ORDERS")
	if err := execute("DROP TABLE IF EXISTS `totals`;", ""); err == nil {
		t.Fatal("missing DROP confirm accepted")
	}
	wantDenied("ksql/execute/drop", "k1/totals")
	if len(fake.requests) != reached {
		t.Fatal("an unconfirmed DROP reached ksqlDB")
	}
}

func TestKsqlEntityTables(t *testing.T) {
	tables := ksqlEntityTables(map[string]any{"@type": "queries", "queries": []any{
		map[string]any{"id": "Q1", "queryString": "CREATE ...", "state": "RUNNING"},
		map[string]any{"id": "Q2", "sinks": []any{"X"}},
	}})
	if len(tables) != 1 || !reflect.DeepEqual(tables[0].ColumnNames, []string{"id", "queryString", "state", "sinks"}) || tables[0].Values[1][3] == nil {
		t.Fatalf("tables=%+v", tables)
	}
	props := ksqlEntityTables(map[string]any{"@type": "properties", "properties": []any{map[string]any{"name": "a", "value": "1"}}})
	if len(props) != 1 || props[0].Header != "properties" {
		t.Fatalf("props=%+v", props)
	}
	unknown := ksqlEntityTables(map[string]any{"@type": "new_kind", "x": 1.0})
	if unknown[0].Header != "Ksql Response" || !reflect.DeepEqual(unknown[0].ColumnNames, []string{"x"}) {
		t.Fatalf("unknown=%+v", unknown)
	}
}
