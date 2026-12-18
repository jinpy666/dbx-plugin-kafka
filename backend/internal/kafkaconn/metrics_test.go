package kafkaconn

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"

	"io.dbx.kafka.plugin/internal/lifecycle"
)

func TestParsePrometheusText(t *testing.T) {
	text := `# HELP kafka_server_BrokerTopicMetrics_FifteenMinuteRate x
# TYPE kafka_server_BrokerTopicMetrics_FifteenMinuteRate gauge
kafka_server_BrokerTopicMetrics_FifteenMinuteRate{name="BytesInPerSec",} 120.5
kafka_server_BrokerTopicMetrics_FifteenMinuteRate{name="BytesOutPerSec"} 80
kafka_server_BrokerTopicMetrics_FifteenMinuteRate{name="BytesInPerSec",topic="orders"} 100
kafka_server_BrokerTopicMetrics_FifteenMinuteRate{name="BytesInPerSec",topic="audit"} 20.5
jvm_memory_bytes_used{area="heap",note="a \"quoted\", \\ value"} 1.5e+09 1700000000000
up NaN
process_open_fds +Inf # {trace_id="x"} 1
`
	samples, err := parsePrometheusText([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 7 || samples[4].Labels["note"] != `a "quoted", \ value` || samples[4].Value != 1.5e9 || !math.IsNaN(samples[5].Value) || !math.IsInf(samples[6].Value, 1) {
		t.Fatalf("samples=%+v", samples)
	}
	in, out, topicIn, _ := ioRates(samples)
	if in == nil || *in != 120.5 || out == nil || *out != 80 || topicIn["orders"] != 100 || topicIn["audit"] != 20.5 {
		t.Fatalf("in=%v out=%v topicIn=%v", in, out, topicIn)
	}
	if _, err := parsePrometheusText([]byte(`bad{label="x} 1`)); err == nil {
		t.Fatal("unterminated label accepted")
	}
	data, _ := json.Marshal(samples[5])
	if string(data) != `{"name":"up","value":"NaN"}` {
		t.Fatalf("NaN json=%s", data)
	}
}

func TestFormatPrometheusTextRoundTrip(t *testing.T) {
	samples := []MetricSample{
		gauge("topic_count", "Number of topics", 2),
		gauge("kafka_topic_partitions", "Number of partitions", 3, "topic", `we"ird\name`),
		{Name: "bad-name", Value: 1},
	}
	text := formatPrometheusText(samples, map[string]string{"cluster": "c1"})
	if !strings.Contains(text, "# HELP topic_count Number of topics\n# TYPE topic_count gauge\ntopic_count{cluster=\"c1\"} 2\n") || !strings.Contains(text, "bad_name{cluster=\"c1\"} 1") {
		t.Fatalf("text=\n%s", text)
	}
	back, err := parsePrometheusText([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range back {
		if s.Name == "kafka_topic_partitions" && s.Labels["topic"] != `we"ird\name` {
			t.Fatalf("label did not round-trip: %q", s.Labels["topic"])
		}
	}
}

func TestParseMetricsSettings(t *testing.T) {
	settings, creds, err := parseMetricsSettings(`{"scrape":{"type":"PROMETHEUS","port":9404},"prometheus":{"url":"http://prom:9090/","auth":"bearer","clusterLabel":"prod"},"pushgateway":{"url":"http://pgw:9091"}}`, `{"prometheus":{"bearerToken":"t"}}`)
	if err != nil {
		t.Fatal(err)
	}
	if settings.Scrape.Path != "/metrics" || settings.Scrape.Type != "prometheus" || settings.Prometheus.URL != "http://prom:9090" || settings.Pushgateway.Job != "kafbat" || creds["prometheus"].BearerToken != "t" {
		t.Fatalf("settings=%+v", settings)
	}
	if s, _, err := parseMetricsSettings(``, ``); err != nil || s != nil {
		t.Fatalf("empty: %v %v", s, err)
	}
	for _, bad := range [][2]string{
		{`{"scrape":{"type":"jmx","port":9999}}`, ``},
		{`{"scrape":{"port":0}}`, ``},
		{`{"prometheus":{"url":"http://u:p@prom:9090"}}`, ``},
		{`{"prometheus":{"url":"http://prom:9090","auth":"basic"}}`, ``},
		{`{"other":{}}`, ``},
		{``, `{"ksql":{}}`},
		{`{"pushgateway":{"url":"http://pgw","job":"a/b"}}`, ``},
	} {
		var invalid *InvalidParamsError
		if _, _, err := parseMetricsSettings(bad[0], bad[1]); !errors.As(err, &invalid) {
			t.Fatalf("%v accepted: %v", bad, err)
		}
	}
}

func TestRenderGraphQuery(t *testing.T) {
	graph := predefinedGraphs[3]
	query, err := renderGraphQuery(graph, `prod"x`, map[string]string{"topic": "orders"})
	if err != nil || query != `kafka_topic_partition_current_offset{cluster="prod\"x",topic = "orders"}` {
		t.Fatalf("query=%q err=%v", query, err)
	}
	if _, err := renderGraphQuery(graph, "c", nil); err == nil {
		t.Fatal("missing parameter accepted")
	}
	if _, err := renderGraphQuery(predefinedGraphs[0], "c", map[string]string{"topic": "x"}); err == nil {
		t.Fatal("unknown parameter accepted")
	}
}

func TestDiskStatsAndGroupState(t *testing.T) {
	dirs := kadm.DescribedAllLogDirs{1: kadm.DescribedLogDirs{"/data": {Broker: 1, Dir: "/data", TotalBytes: 1000, UsableBytes: 400, Topics: kadm.DescribedLogDirTopics{
		"orders": {0: {Size: 10}, 1: {Size: 5}},
		"audit":  {0: {Size: 1}},
	}}}}
	brokers, topics := diskStatsFromLogDirs(dirs)
	if b := brokers[1]; b.segmentSize != 16 || b.segmentCount != 3 || b.total != 1000 || b.usable != 400 || topics["orders"] != 15 {
		t.Fatalf("brokers=%+v topics=%v", brokers[1], topics)
	}
	if groupStateOrdinal("Stable") != 3 || groupStateOrdinal("Empty") != 5 || groupStateOrdinal("???") != 0 {
		t.Fatal("group state ordinals")
	}
}

func TestGraphDataAgainstFakePrometheus(t *testing.T) {
	var promForm url.Values
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(401)
			return
		}
		_ = r.ParseForm()
		promForm = r.PostForm
		if strings.Contains(promForm.Get("query"), "BROKEN") {
			w.WriteHeader(400)
			_, _ = io.WriteString(w, `{"status":"error","errorType":"bad_data","error":"parse error"}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"node_id":"1"},"values":[[1700000000,"42"]]}]}}`)
	}))
	defer prom.Close()

	s := NewService()
	t.Cleanup(s.CloseAll)
	config, _ := json.Marshal(map[string]any{"prometheus": map[string]any{"url": prom.URL, "auth": "bearer", "clusterLabel": "prod"}, "pushgateway": map[string]any{"url": prom.URL}})
	if err := s.Connect(&lifecycle.Params{Connection: lifecycle.Connection{ID: "m", Name: "conn", ExternalConfig: map[string]any{
		"bootstrap_servers": "127.0.0.1:1", "metrics_config": string(config),
	}, Secrets: map[string]any{"metrics_credentials": `{"prometheus":{"bearerToken":"tok"}}`}}}); err != nil {
		t.Fatal(err)
	}
	settings, err := s.MetricsSettings(MetricsRequest{ConnectionID: "m"})
	if err != nil || settings["clusterLabel"] != "prod" || settings["scrape"].(*MetricsScrape) != nil {
		t.Fatalf("settings=%v err=%v", settings, err)
	}
	data, _ := json.Marshal(settings)
	if strings.Contains(string(data), "tok") {
		t.Fatal("settings leaked a credential")
	}
	list, _ := s.GraphsList(MetricsRequest{ConnectionID: "m"})
	if len(list["graphs"].([]GraphDescription)) != 4 {
		t.Fatalf("graphs=%v", list)
	}
	raw, err := s.GraphData(context.Background(), MetricsRequest{ConnectionID: "m", ID: "kafka_topic_partition_current_offset_per_topic_ts", Parameters: map[string]string{"topic": "orders"}, From: "2026-12-01T00:00:00Z", To: "2026-12-02T00:00:00Z"})
	if err != nil || !strings.Contains(string(raw), `"resultType":"matrix"`) {
		t.Fatalf("raw=%s err=%v", raw, err)
	}
	if promForm.Get("query") != `kafka_topic_partition_current_offset{cluster="prod",topic = "orders"}` || promForm.Get("step") != "432" || promForm.Get("start") != "1796083200" {
		t.Fatalf("form=%v", promForm)
	}
	if _, err := s.GraphData(context.Background(), MetricsRequest{ConnectionID: "m", ID: "nope"}); err == nil {
		t.Fatal("unknown graph accepted")
	}
	if _, err := s.GraphData(context.Background(), MetricsRequest{ConnectionID: "m", ID: "broker_bytes_disk_ts", From: "2026-12-02T00:00:00Z", To: "2026-12-01T00:00:00Z"}); err == nil {
		t.Fatal("reversed range accepted")
	}
}

func TestScrapedTypesSurviveExport(t *testing.T) {
	samples, err := parsePrometheusText([]byte("# TYPE requests_total counter\nrequests_total 5\n# TYPE req_seconds histogram\nreq_seconds_bucket{le=\"1\"} 2\n# TYPE mem gauge\nmem 3\nloose 1\n"))
	if err != nil {
		t.Fatal(err)
	}
	text := formatPrometheusText(samples, nil)
	for _, want := range []string{"# TYPE requests_total counter", "# TYPE req_seconds_bucket untyped", "# TYPE mem gauge", "# TYPE loose untyped"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in\n%s", want, text)
		}
	}
	if !pushgatewayReserved("process_cpu_seconds_total") || pushgatewayReserved("kafka_server_x") {
		t.Fatal("pushgateway reserved prefixes")
	}
}
