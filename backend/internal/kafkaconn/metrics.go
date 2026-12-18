package kafkaconn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Metrics follow kafbat's three parts:
//   - inferred metrics computed from the admin API (InferredMetricsScraper),
//   - broker metrics scraped from a Prometheus exporter on each broker
//     (PrometheusScraper + IoRatesMetricsScanner),
//   - graphs: predefined PromQL against a Prometheus server (GraphsService),
//     plus an on-demand push to a Pushgateway (PrometheusPushGatewaySink) and
//     a Prometheus text export (PrometheusMetricsExposer).

const (
	metricsBodyLimit   = 16 << 20
	metricsSampleLimit = 50000
)

// MetricsSettings is the public part of metrics_config.
type MetricsSettings struct {
	Scrape      *MetricsScrape      `json:"scrape,omitempty"`
	Prometheus  *MetricsPrometheus  `json:"prometheus,omitempty"`
	Pushgateway *MetricsPushgateway `json:"pushgateway,omitempty"`
}

// MetricsScrape is kafbat's metrics.type=PROMETHEUS: one exporter per broker
// at <scheme>://<broker host>:<port><path>.
type MetricsScrape struct {
	Type string `json:"type"`
	Port int    `json:"port"`
	Path string `json:"path,omitempty"`
	SSL  bool   `json:"ssl,omitempty"`
	Auth string `json:"auth,omitempty"`
}

type MetricsPrometheus struct {
	URL  string `json:"url"`
	Auth string `json:"auth,omitempty"`
	// ClusterLabel is the value of the cluster="..." label the graphs filter on
	// (kafbat uses the cluster name); defaults to the connection name.
	ClusterLabel string `json:"clusterLabel,omitempty"`
}

type MetricsPushgateway struct {
	URL  string `json:"url"`
	Auth string `json:"auth,omitempty"`
	Job  string `json:"job,omitempty"`
}

// MetricSample is kafbat's Metric {name, labels, value}.
type MetricSample struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Value  float64           `json:"value"`
	help   string
	// typ is the exposition type (gauge, counter or untyped) used on export.
	typ string
}

// MarshalJSON keeps NaN / Inf samples representable.
func (m MetricSample) MarshalJSON() ([]byte, error) {
	type plain struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels,omitempty"`
		Value  any               `json:"value"`
	}
	var value any = m.Value
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		value = formatMetricValue(m.Value)
	}
	return json.Marshal(plain{m.Name, m.Labels, value})
}

type MetricsRequest struct {
	ConnectionID string            `json:"connectionId"`
	BrokerID     *int32            `json:"brokerId"`
	ID           string            `json:"id"`
	Parameters   map[string]string `json:"parameters"`
	From         string            `json:"from"`
	To           string            `json:"to"`
}

var metricsServiceKeys = map[string]bool{"scrape": true, "prometheus": true, "pushgateway": true}

func parseMetricsSettings(raw, rawSecrets string) (*MetricsSettings, map[string]ConnectCredentials, error) {
	invalid := func(message string) (*MetricsSettings, map[string]ConnectCredentials, error) {
		return nil, nil, &InvalidParamsError{Msg: message}
	}
	settings := &MetricsSettings{}
	credentials := map[string]ConnectCredentials{}
	if len(raw) > 64<<10 || len(rawSecrets) > 1<<20 {
		return invalid("Metrics configuration is too large")
	}
	if strings.TrimSpace(raw) != "" {
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		if err := d.Decode(settings); err != nil || d.Decode(new(any)) != io.EOF {
			return invalid("metrics_config must be a JSON object with scrape, prometheus and/or pushgateway")
		}
	}
	if strings.TrimSpace(rawSecrets) != "" {
		d := json.NewDecoder(strings.NewReader(rawSecrets))
		d.DisallowUnknownFields()
		if err := d.Decode(&credentials); err != nil || d.Decode(new(any)) != io.EOF {
			return invalid("metrics_credentials must be a JSON object keyed by scrape, prometheus or pushgateway")
		}
	}
	for key := range credentials {
		if !metricsServiceKeys[key] {
			return invalid("metrics_credentials keys must be scrape, prometheus or pushgateway")
		}
	}
	checkAuth := func(key, auth string) (string, error) {
		if auth == "" {
			auth = "none"
		}
		secret := credentials[key]
		switch {
		case auth != "none" && auth != "basic" && auth != "bearer":
			return "", &InvalidParamsError{Msg: "metrics " + key + " auth must be none, basic or bearer"}
		case auth == "basic" && (secret.Username == "" || secret.Password == ""):
			return "", &InvalidParamsError{Msg: "metrics " + key + " basic authentication requires username and password in metrics_credentials"}
		case auth == "bearer" && (secret.BearerToken == "" || strings.ContainsAny(secret.BearerToken, "\r\n")):
			return "", &InvalidParamsError{Msg: "metrics " + key + " bearer authentication requires a valid token in metrics_credentials"}
		case (secret.TLSClientCert == "") != (secret.TLSClientKey == ""):
			return "", &InvalidParamsError{Msg: "metrics " + key + " mTLS requires both tlsClientCert and tlsClientKey"}
		}
		client, err := newServiceClient("metrics "+key, ConnectCluster{URL: "http://validate.invalid", Auth: auth}, secret)
		if err != nil {
			return "", &InvalidParamsError{Msg: err.Error()}
		}
		client.http.CloseIdleConnections()
		return auth, nil
	}
	checkURL := func(key, raw string) (string, error) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		u, err := url.Parse(trimmed)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(trimmed) > 2048 || strings.Contains(u.Path, "..") {
			return "", &InvalidParamsError{Msg: "metrics " + key + " url must be an HTTP(S) URL without credentials, query, fragment or traversal"}
		}
		return trimmed, nil
	}
	var err error
	if s := settings.Scrape; s != nil {
		if s.Type == "" {
			s.Type = "prometheus"
		}
		if !strings.EqualFold(s.Type, "prometheus") {
			return invalid("metrics scrape type must be prometheus (JMX needs a JVM and is not supported)")
		}
		s.Type = "prometheus"
		if s.Port < 1 || s.Port > 65535 {
			return invalid("metrics scrape port must be between 1 and 65535")
		}
		if s.Path == "" {
			s.Path = "/metrics"
		}
		if !strings.HasPrefix(s.Path, "/") || strings.ContainsAny(s.Path, "?#") || strings.Contains(s.Path, "..") || len(s.Path) > 512 {
			return invalid("metrics scrape path must be an absolute path without query or traversal")
		}
		if s.Auth, err = checkAuth("scrape", s.Auth); err != nil {
			return nil, nil, err
		}
	}
	if p := settings.Prometheus; p != nil {
		if p.URL, err = checkURL("prometheus", p.URL); err != nil {
			return nil, nil, err
		}
		if p.Auth, err = checkAuth("prometheus", p.Auth); err != nil {
			return nil, nil, err
		}
		if len(p.ClusterLabel) > 256 {
			return invalid("metrics prometheus clusterLabel is too long")
		}
	}
	if p := settings.Pushgateway; p != nil {
		if p.URL, err = checkURL("pushgateway", p.URL); err != nil {
			return nil, nil, err
		}
		if p.Auth, err = checkAuth("pushgateway", p.Auth); err != nil {
			return nil, nil, err
		}
		if p.Job == "" {
			p.Job = "kafbat"
		}
		if !promLabelName.MatchString(p.Job) {
			return invalid("metrics pushgateway job must use letters, digits and underscores")
		}
	}
	if settings.Scrape == nil && settings.Prometheus == nil && settings.Pushgateway == nil {
		settings = nil
	}
	return settings, credentials, nil
}

func (e *connEntry) metricsClient(key, rawURL, auth string) (*connectClient, error) {
	client, err := newServiceClient("metrics "+key, ConnectCluster{Name: key, URL: rawURL, Auth: auth}, e.secrets.MetricsCredentials[key])
	if err != nil {
		return nil, err
	}
	if e.target.Proxy != nil {
		dialer, dialErr := e.runtimeProxyDialer(nil)
		if dialErr != nil {
			client.http.CloseIdleConnections()
			return nil, errors.New("metrics proxy route is invalid")
		}
		client.http.Transport.(*http.Transport).DialContext = dialer
	}
	return client, nil
}

// rawRequest sends a request with the service's auth and returns the body;
// upstream error bodies are dropped like the Connect client does.
func (c *connectClient) rawRequest(ctx context.Context, method, path string, contentType string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.cluster.URL+path, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New(c.label + " request could not be constructed")
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	switch c.cluster.Auth {
	case "basic":
		req.SetBasicAuth(c.credentials.Username, c.credentials.Password)
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+c.credentials.BearerToken)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, errors.New(c.label + " request cancelled or timed out")
		}
		return nil, errors.New(c.label + " connection failed; check network, TLS and endpoint settings")
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, metricsBodyLimit+1))
	if err != nil || len(raw) > metricsBodyLimit {
		return nil, errors.New(c.label + " response is unreadable or exceeds 16 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return raw, &connectHTTPError{c.label, resp.StatusCode}
	}
	return raw, nil
}

// --- Prometheus text format -------------------------------------------------

var promMetricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
var promLabelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// parsePrometheusText reads the text exposition format (0.0.4 / OpenMetrics
// samples). Comments, timestamps and exemplars are ignored.
func parsePrometheusText(data []byte) ([]MetricSample, error) {
	samples := []MetricSample{}
	types := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "# TYPE ") {
			if fields := strings.Fields(line); len(fields) == 4 {
				types[fields[2]] = strings.ToLower(fields[3])
			}
			continue
		}
		if line == "" || line[0] == '#' {
			continue
		}
		if i := strings.Index(line, " # "); i >= 0 { // OpenMetrics exemplar
			line = line[:i]
		}
		sample, err := parsePrometheusLine(line)
		if err != nil {
			return nil, err
		}
		sample.typ = exportType(types, sample.Name)
		samples = append(samples, sample)
		if len(samples) > metricsSampleLimit {
			return nil, fmt.Errorf("metrics endpoint returned more than %d samples", metricsSampleLimit)
		}
	}
	return samples, nil
}

func parsePrometheusLine(line string) (MetricSample, error) {
	bad := func() (MetricSample, error) {
		if len(line) > 80 {
			line = line[:80] + "…"
		}
		return MetricSample{}, fmt.Errorf("invalid Prometheus sample line: %q", line)
	}
	end := strings.IndexAny(line, "{ \t")
	if end <= 0 {
		return bad()
	}
	sample := MetricSample{Name: line[:end]}
	rest := line[end:]
	if strings.HasPrefix(rest, "{") {
		labels := map[string]string{}
		i := 1
		for {
			for i < len(rest) && (rest[i] == ' ' || rest[i] == ',') {
				i++
			}
			if i >= len(rest) {
				return bad()
			}
			if rest[i] == '}' {
				i++
				break
			}
			eq := strings.IndexByte(rest[i:], '=')
			if eq <= 0 || i+eq+1 >= len(rest) || rest[i+eq+1] != '"' {
				return bad()
			}
			name := strings.TrimSpace(rest[i : i+eq])
			j := i + eq + 2
			var value strings.Builder
			for ; j < len(rest) && rest[j] != '"'; j++ {
				if rest[j] == '\\' && j+1 < len(rest) {
					j++
					switch rest[j] {
					case 'n':
						value.WriteByte('\n')
					default:
						value.WriteByte(rest[j])
					}
					continue
				}
				value.WriteByte(rest[j])
			}
			if j >= len(rest) {
				return bad()
			}
			labels[name] = value.String()
			i = j + 1
		}
		sample.Labels = labels
		rest = rest[i:]
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return bad()
	}
	value, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return bad()
	}
	sample.Value = value
	return sample, nil
}

// exportType maps a scraped family type to one that a single sample line can
// carry: histogram / summary parts (and unknown types) become untyped.
func exportType(types map[string]string, name string) string {
	switch types[name] {
	case "gauge", "counter":
		return types[name]
	case "":
		for _, suffix := range []string{"_bucket", "_sum", "_count", "_created", "_total"} {
			if base := strings.TrimSuffix(name, suffix); base != name {
				if t := types[base]; t == "counter" && suffix == "_total" {
					return "counter"
				}
			}
		}
	}
	return "untyped"
}

func formatMetricValue(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func escapeLabelValue(v string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(v)
}

func sanitizeMetricName(name string) string {
	var b strings.Builder
	for i, r := range name {
		ok := r == '_' || r == ':' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// formatPrometheusText writes samples grouped by name with # HELP / # TYPE
// lines. extra labels (e.g. cluster) are added to every sample.
func formatPrometheusText(samples []MetricSample, extra map[string]string) string {
	byName := map[string][]MetricSample{}
	names := []string{}
	for _, sample := range samples {
		name := sanitizeMetricName(sample.Name)
		if _, ok := byName[name]; !ok {
			names = append(names, name)
		}
		byName[name] = append(byName[name], sample)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		group := byName[name]
		if group[0].help != "" {
			fmt.Fprintf(&b, "# HELP %s %s\n", name, strings.ReplaceAll(group[0].help, "\n", " "))
		}
		typ := group[0].typ
		if typ == "" {
			typ = "gauge"
		}
		fmt.Fprintf(&b, "# TYPE %s %s\n", name, typ)
		for _, sample := range group {
			labels := map[string]string{}
			for k, v := range sample.Labels {
				labels[k] = v
			}
			for k, v := range extra {
				if _, ok := labels[k]; !ok {
					labels[k] = v
				}
			}
			keys := make([]string, 0, len(labels))
			for k := range labels {
				if promLabelName.MatchString(k) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			b.WriteString(name)
			if len(keys) > 0 {
				b.WriteByte('{')
				for i, k := range keys {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, `%s="%s"`, k, escapeLabelValue(labels[k]))
				}
				b.WriteByte('}')
			}
			b.WriteByte(' ')
			b.WriteString(formatMetricValue(sample.Value))
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// --- inferred metrics -------------------------------------------------------

// groupStateOrdinal is org.apache.kafka.common.ConsumerGroupState.ordinal().
func groupStateOrdinal(state string) float64 {
	switch strings.ToLower(strings.ReplaceAll(state, "_", "")) {
	case "preparingrebalance":
		return 1
	case "completingrebalance":
		return 2
	case "stable":
		return 3
	case "dead":
		return 4
	case "empty":
		return 5
	case "assigning":
		return 6
	case "reconciling":
		return 7
	}
	return 0
}

type brokerDiskStats struct {
	segmentSize, segmentCount int64
	usable, total             int64
	hasSpace                  bool
}

func diskStatsFromLogDirs(dirs kadm.DescribedAllLogDirs) (map[int32]*brokerDiskStats, map[string]int64) {
	brokers := map[int32]*brokerDiskStats{}
	topics := map[string]int64{}
	for broker, logDirs := range dirs {
		stats := &brokerDiskStats{}
		brokers[broker] = stats
		for _, dir := range logDirs {
			if dir.Err != nil {
				continue
			}
			if dir.TotalBytes >= 0 && dir.UsableBytes >= 0 {
				stats.hasSpace = true
				stats.total += dir.TotalBytes
				stats.usable += dir.UsableBytes
			}
			for topic, partitions := range dir.Topics {
				for _, partition := range partitions {
					stats.segmentSize += partition.Size
					stats.segmentCount++
					topics[topic] += partition.Size
				}
			}
		}
	}
	return brokers, topics
}

func gauge(name, help string, value float64, labels ...string) MetricSample {
	var m map[string]string
	if len(labels) > 0 {
		m = map[string]string{}
		for i := 0; i+1 < len(labels); i += 2 {
			m[labels[i]] = labels[i+1]
		}
	}
	return MetricSample{Name: name, Labels: m, Value: value, help: help}
}

// inferredMetrics mirrors kafbat InferredMetricsScraper (same names, labels
// and help texts).
func inferredMetrics(ctx context.Context, admin *kadm.Client) ([]MetricSample, error) {
	meta, err := admin.Metadata(ctx)
	if err != nil {
		return nil, err
	}
	out := []MetricSample{gauge("broker_count", "Number of brokers in the Kafka cluster", float64(len(meta.Brokers)))}
	dirs, dirsErr := admin.DescribeAllLogDirs(ctx, nil)
	brokerDisk, topicDisk := map[int32]*brokerDiskStats{}, map[string]int64{}
	if dirsErr == nil {
		brokerDisk, topicDisk = diskStatsFromLogDirs(dirs)
	}
	for _, broker := range meta.Brokers {
		id := strconv.Itoa(int(broker.NodeID))
		stats := brokerDisk[broker.NodeID]
		if stats == nil {
			continue
		}
		out = append(out, gauge("broker_bytes_disk", "Written disk size in bytes of a broker", float64(stats.segmentSize), "node_id", id))
		if stats.hasSpace {
			out = append(out,
				gauge("broker_bytes_usable", "Usable disk size in bytes of a broker", float64(stats.usable), "node_id", id),
				gauge("broker_bytes_total", "Total disk size in bytes of a broker", float64(stats.total), "node_id", id))
		}
	}

	topicNames := meta.Topics.Names()
	sort.Strings(topicNames)
	out = append(out, gauge("topic_count", "Number of topics in the Kafka cluster", float64(len(topicNames))))
	starts, _ := admin.ListStartOffsets(ctx, topicNames...)
	ends, _ := admin.ListEndOffsets(ctx, topicNames...)
	endOffsets := map[string]map[int32]int64{}
	for _, name := range topicNames {
		detail := meta.Topics[name]
		out = append(out, gauge("kafka_topic_partitions", "Number of partitions for this Topic", float64(len(detail.Partitions)), "topic", name))
		for _, p := range detail.Partitions.Sorted() {
			part := strconv.Itoa(int(p.Partition))
			if o, ok := ends.Lookup(name, p.Partition); ok && o.Err == nil {
				if endOffsets[name] == nil {
					endOffsets[name] = map[int32]int64{}
				}
				endOffsets[name][p.Partition] = o.Offset
				out = append(out, gauge("kafka_topic_partition_next_offset", "Current (next) Offset of a Broker at Topic/Partition", float64(o.Offset), "topic", name, "partition", part))
			}
			if o, ok := starts.Lookup(name, p.Partition); ok && o.Err == nil {
				out = append(out, gauge("kafka_topic_partition_oldest_offset", "Oldest Offset of a Broker at Topic/Partition", float64(o.Offset), "topic", name, "partition", part))
			}
			out = append(out,
				gauge("kafka_topic_partition_in_sync_replica", "Number of In-Sync Replicas for this Topic/Partition", float64(len(p.ISR)), "topic", name, "partition", part),
				gauge("kafka_topic_partition_replicas", "Number of Replicas for this Topic/Partition", float64(len(p.Replicas)), "topic", name, "partition", part),
				gauge("kafka_topic_partition_leader", "Leader Broker ID of this Topic/Partition (-1, if no leader)", float64(p.Leader), "topic", name, "partition", part))
		}
		if dirsErr == nil {
			out = append(out, gauge("topic_bytes_disk", "Disk size in bytes of a topic", float64(topicDisk[name]), "topic", name))
		}
	}

	listed, err := admin.ListGroups(ctx)
	if err != nil {
		return out, nil
	}
	groups := listed.Groups()
	sort.Strings(groups)
	out = append(out, gauge("group_count", "Number of consumer groups in the Kafka cluster", float64(len(groups))))
	if len(groups) == 0 {
		return out, nil
	}
	described, _ := admin.DescribeGroups(ctx, groups...)
	fetched := admin.FetchManyOffsets(ctx, groups...)
	for _, group := range groups {
		if d, ok := described[group]; ok && d.Err == nil {
			hosts := map[string]bool{}
			for _, member := range d.Members {
				hosts[member.ClientHost] = true
			}
			out = append(out,
				gauge("group_state", "State of the consumer group, value = ordinal of org.apache.kafka.common.ConsumerGroupState", groupStateOrdinal(d.State), "group", group),
				gauge("group_member_count", "Number of member assignments in the consumer group.", float64(len(d.Members)), "group", group),
				gauge("group_host_count", "Number of distinct hosts in the consumer group.", float64(len(hosts)), "group", group))
		}
		offsets, ok := fetched[group]
		if !ok || offsets.Err != nil {
			continue
		}
		offsets.Fetched.Each(func(o kadm.OffsetResponse) {
			if o.Err != nil || o.At < 0 {
				return
			}
			part := strconv.Itoa(int(o.Partition))
			out = append(out, gauge("kafka_consumergroup_current_offset", "Current Offset of a ConsumerGroup at Topic/Partition", float64(o.At), "consumergroup", group, "topic", o.Topic, "partition", part))
			if end, ok := endOffsets[o.Topic][o.Partition]; ok {
				out = append(out, gauge("kafka_consumergroup_lag", "Current Approximate Lag of a ConsumerGroup at Topic/Partition", float64(end-o.At), "consumergroup", group, "topic", o.Topic, "partition", part))
			}
		})
	}
	return out, nil
}

// --- broker scraping --------------------------------------------------------

type BrokerMetrics struct {
	BrokerID       int32          `json:"brokerId"`
	SegmentSize    *int64         `json:"segmentSize,omitempty"`
	SegmentCount   *int64         `json:"segmentCount,omitempty"`
	BytesInPerSec  *float64       `json:"bytesInPerSec,omitempty"`
	BytesOutPerSec *float64       `json:"bytesOutPerSec,omitempty"`
	Metrics        []MetricSample `json:"metrics"`
	Scraped        bool           `json:"scraped"`
	Error          string         `json:"error,omitempty"`
}

// ioRates is kafbat IoRatesMetricsScanner: BrokerTopicMetrics *FifteenMinuteRate
// with name=BytesInPerSec / BytesOutPerSec (broker total when it is the only label).
func ioRates(samples []MetricSample) (in, out *float64, topicIn, topicOut map[string]float64) {
	topicIn, topicOut = map[string]float64{}, map[string]float64{}
	for _, s := range samples {
		lower := strings.ToLower(s.Name)
		if !strings.Contains(lower, "brokertopicmetrics") || !strings.HasSuffix(lower, "fifteenminuterate") {
			continue
		}
		name := ""
		for k, v := range s.Labels {
			if k == "name" {
				name = v
			}
		}
		value := s.Value
		if topic, ok := s.Labels["topic"]; ok {
			switch {
			case strings.EqualFold(name, "BytesInPerSec"):
				topicIn[topic] += value
			case strings.EqualFold(name, "BytesOutPerSec"):
				topicOut[topic] += value
			}
			continue
		}
		if len(s.Labels) != 1 {
			continue
		}
		switch {
		case strings.EqualFold(name, "BytesInPerSec") && in == nil:
			in = &value
		case strings.EqualFold(name, "BytesOutPerSec") && out == nil:
			out = &value
		}
	}
	return in, out, topicIn, topicOut
}

func (e *connEntry) scrapeBroker(ctx context.Context, host string) ([]MetricSample, error) {
	scrape := e.profile.Metrics.Scrape
	scheme := "http"
	if scrape.SSL {
		scheme = "https"
	}
	base := (&url.URL{Scheme: scheme, Host: hostPort(host, scrape.Port)}).String()
	client, err := e.metricsClient("scrape", base, scrape.Auth)
	if err != nil {
		return nil, err
	}
	defer client.http.CloseIdleConnections()
	raw, err := client.rawRequest(ctx, "GET", scrape.Path, "", nil)
	if err != nil {
		return nil, err
	}
	return parsePrometheusText(raw)
}

func hostPort(host string, port int) string {
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	return host + ":" + strconv.Itoa(port)
}

// --- service methods --------------------------------------------------------

func (s *Service) metricsEntry(connectionID string) (*connEntry, error) {
	entry := s.lookup(connectionID)
	if entry == nil {
		return nil, errConnectionNotFound(connectionID)
	}
	return entry, nil
}

func (s *Service) MetricsSettings(req MetricsRequest) (map[string]any, error) {
	entry, err := s.metricsEntry(req.ConnectionID)
	if err != nil {
		return nil, err
	}
	settings := MetricsSettings{}
	if entry.profile.Metrics != nil {
		settings = *entry.profile.Metrics
	}
	clusterLabel := ""
	if settings.Prometheus != nil {
		clusterLabel = metricsClusterLabel(entry.profile)
	}
	return map[string]any{"scrape": settings.Scrape, "prometheus": settings.Prometheus, "pushgateway": settings.Pushgateway, "clusterLabel": clusterLabel}, nil
}

func metricsClusterLabel(profile Profile) string {
	if profile.Metrics != nil && profile.Metrics.Prometheus != nil && profile.Metrics.Prometheus.ClusterLabel != "" {
		return profile.Metrics.Prometheus.ClusterLabel
	}
	return profile.Name
}

// ClusterMetrics returns kafbat's inferred metrics.
func (s *Service) ClusterMetrics(ctx context.Context, req MetricsRequest) (map[string]any, error) {
	var samples []MetricSample
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var err error
		samples, err = inferredMetrics(cctx, kadm.NewClient(client))
		return err
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"metrics": samples, "collectedAt": time.Now().UnixMilli()}, nil
}

// BrokerMetrics is kafbat getBrokersMetrics: log-dir segment stats plus the
// broker's scraped exporter metrics and IO rates.
func (s *Service) BrokerMetrics(ctx context.Context, req MetricsRequest) (*BrokerMetrics, error) {
	if req.BrokerID == nil {
		return nil, &InvalidParamsError{Msg: "brokerId is required"}
	}
	entry, err := s.metricsEntry(req.ConnectionID)
	if err != nil {
		return nil, err
	}
	result := &BrokerMetrics{BrokerID: *req.BrokerID, Metrics: []MetricSample{}}
	host := ""
	err = s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		brokers, err := admin.ListBrokers(cctx)
		if err != nil {
			return err
		}
		found := false
		for _, broker := range brokers {
			if broker.NodeID == *req.BrokerID {
				host, found = broker.Host, true
			}
		}
		if !found {
			return &InvalidParamsError{Msg: "Unknown broker id"}
		}
		dirs, err := admin.DescribeBrokerLogDirs(cctx, *req.BrokerID, nil)
		if err == nil {
			stats, _ := diskStatsFromLogDirs(kadm.DescribedAllLogDirs{*req.BrokerID: dirs})
			if st := stats[*req.BrokerID]; st != nil {
				result.SegmentSize, result.SegmentCount = &st.segmentSize, &st.segmentCount
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if entry.profile.Metrics == nil || entry.profile.Metrics.Scrape == nil {
		return result, nil
	}
	sctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	samples, err := entry.scrapeBroker(sctx, host)
	if err != nil {
		result.Error = err.Error()
		return result, nil
	}
	sort.SliceStable(samples, func(i, j int) bool { return samples[i].Name < samples[j].Name })
	result.Metrics, result.Scraped = samples, true
	result.BytesInPerSec, result.BytesOutPerSec, _, _ = ioRates(samples)
	return result, nil
}

// collectExport gathers inferred metrics plus every broker's scraped metrics
// (labelled node_id) for the Prometheus export and the Pushgateway push.
func (s *Service) collectExport(ctx context.Context, connectionID string) ([]MetricSample, []string, error) {
	entry, err := s.metricsEntry(connectionID)
	if err != nil {
		return nil, nil, err
	}
	var samples []MetricSample
	var brokers kadm.BrokerDetails
	err = s.withAdmin(connectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var err error
		if samples, err = inferredMetrics(cctx, admin); err != nil {
			return err
		}
		brokers, err = admin.ListBrokers(cctx)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	warnings := []string{}
	if entry.profile.Metrics == nil || entry.profile.Metrics.Scrape == nil {
		return samples, warnings, nil
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	for _, broker := range brokers {
		wg.Add(1)
		go func(broker kadm.BrokerDetail) {
			defer wg.Done()
			scraped, err := entry.scrapeBroker(sctx, broker.Host)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				warnings = append(warnings, fmt.Sprintf("broker %d: %v", broker.NodeID, err))
				return
			}
			for _, sample := range scraped {
				labels := map[string]string{"node_id": strconv.Itoa(int(broker.NodeID))}
				for k, v := range sample.Labels {
					labels[k] = v
				}
				sample.Labels = labels
				samples = append(samples, sample)
			}
		}(broker)
	}
	wg.Wait()
	sort.Strings(warnings)
	return samples, warnings, nil
}

// ExportMetrics is kafbat exposeClusterMetrics: Prometheus text.
func (s *Service) ExportMetrics(ctx context.Context, req MetricsRequest) (map[string]any, error) {
	samples, warnings, err := s.collectExport(ctx, req.ConnectionID)
	if err != nil {
		return nil, err
	}
	return map[string]any{"text": formatPrometheusText(samples, nil), "count": len(samples), "warnings": warnings}, nil
}

// PushMetrics is kafbat's Pushgateway sink, on demand: PUT replaces the
// group job=<job>,cluster=<clusterLabel>.
func (s *Service) PushMetrics(ctx context.Context, req MetricsRequest) (result any, resultErr error) {
	entry, err := s.metricsEntry(req.ConnectionID)
	if err != nil {
		return nil, err
	}
	if entry.profile.Metrics == nil || entry.profile.Metrics.Pushgateway == nil {
		return nil, &InvalidParamsError{Msg: "No pushgateway is configured in metrics_config"}
	}
	gateway := entry.profile.Metrics.Pushgateway
	cluster := metricsClusterLabel(entry.profile)
	defer func() {
		state := "success"
		if resultErr != nil {
			state = "error"
		}
		s.emitAudit(req.ConnectionID, "metrics/push", gateway.Job+"/"+cluster, state, "")
	}()
	samples, warnings, err := s.collectExport(ctx, req.ConnectionID)
	if err != nil {
		return nil, err
	}
	client, err := entry.metricsClient("pushgateway", gateway.URL, gateway.Auth)
	if err != nil {
		return nil, err
	}
	defer client.http.CloseIdleConnections()
	pctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	// The Pushgateway rejects families it exports itself (process_*, go_*,
	// push_*), so the broker exporters' copies of those stay out of the push.
	kept := samples[:0]
	for _, sample := range samples {
		if !pushgatewayReserved(sample.Name) {
			kept = append(kept, sample)
		}
	}
	samples = kept
	// cluster is a grouping label, so it must not repeat inside the body.
	for i := range samples {
		if _, ok := samples[i].Labels["cluster"]; ok {
			labels := map[string]string{}
			for k, v := range samples[i].Labels {
				if k != "cluster" {
					labels[k] = v
				}
			}
			labels["exported_cluster"] = samples[i].Labels["cluster"]
			samples[i].Labels = labels
		}
	}
	path := "/metrics/job/" + url.PathEscape(gateway.Job) + "/cluster/" + url.PathEscape(cluster)
	if cluster == "" {
		path = "/metrics/job/" + url.PathEscape(gateway.Job)
	}
	if _, err := client.rawRequest(pctx, "PUT", path, "text/plain; version=0.0.4", []byte(formatPrometheusText(samples, nil))); err != nil {
		return nil, err
	}
	return map[string]any{"success": true, "pushed": len(samples), "warnings": warnings}, nil
}

func pushgatewayReserved(name string) bool {
	for _, prefix := range []string{"process_", "go_", "push_", "pushgateway_", "promhttp_"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// --- graphs ----------------------------------------------------------------

// GraphDescription is kafbat's GraphDescription.
type GraphDescription struct {
	ID            string           `json:"id"`
	Type          string           `json:"type"`
	DefaultPeriod string           `json:"defaultPeriod,omitempty"`
	Parameters    []GraphParameter `json:"parameters"`
	query         string
}

type GraphParameter struct {
	Name string `json:"name"`
}

// predefinedGraphs is kafbat GraphDescriptions.PREDEFINED_GRAPHS.
var predefinedGraphs = []GraphDescription{
	{ID: "broker_bytes_disk_ts", Type: "range", DefaultPeriod: "P7D", Parameters: []GraphParameter{}, query: `broker_bytes_disk{cluster="${cluster}"}`},
	{ID: "broker_bytes_disk", Type: "instant", Parameters: []GraphParameter{}, query: `broker_bytes_disk{cluster="${cluster}"}`},
	{ID: "kafka_topic_partition_current_offset", Type: "instant", Parameters: []GraphParameter{}, query: `kafka_topic_partition_current_offset{cluster="${cluster}"}`},
	{ID: "kafka_topic_partition_current_offset_per_topic_ts", Type: "range", DefaultPeriod: "P7D", Parameters: []GraphParameter{{Name: "topic"}}, query: `kafka_topic_partition_current_offset{cluster="${cluster}",topic = "${topic}"}`},
}

func (s *Service) GraphsList(req MetricsRequest) (map[string]any, error) {
	entry, err := s.metricsEntry(req.ConnectionID)
	if err != nil {
		return nil, err
	}
	if entry.profile.Metrics == nil || entry.profile.Metrics.Prometheus == nil {
		return map[string]any{"graphs": []GraphDescription{}}, nil
	}
	return map[string]any{"graphs": predefinedGraphs}, nil
}

func promStringEscape(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}

// renderGraphQuery fills ${cluster} and the declared parameters (kafbat
// PromQueryTemplate); every declared parameter must be given.
func renderGraphQuery(graph GraphDescription, cluster string, params map[string]string) (string, error) {
	values := map[string]string{"cluster": cluster}
	for _, p := range graph.Parameters {
		v, ok := params[p.Name]
		if !ok || v == "" {
			return "", &InvalidParamsError{Msg: "Missing graph parameter: " + p.Name}
		}
		if len(v) > 512 {
			return "", &InvalidParamsError{Msg: "Graph parameter is too long: " + p.Name}
		}
		values[p.Name] = v
	}
	for name := range params {
		if _, ok := values[name]; !ok || name == "cluster" {
			return "", &InvalidParamsError{Msg: "Unknown graph parameter: " + name}
		}
	}
	query := graph.query
	for name, v := range values {
		query = strings.ReplaceAll(query, "${"+name+"}", promStringEscape(v))
	}
	return query, nil
}

func parseGraphTime(raw string, fallback time.Time) (time.Time, error) {
	if raw == "" {
		return fallback, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, &InvalidParamsError{Msg: "from/to must be RFC 3339 timestamps"}
	}
	return t, nil
}

// graphStep keeps a range query near 200 points (Prometheus caps at 11000).
func graphStep(from, to time.Time) time.Duration {
	step := to.Sub(from) / 200
	if step < 15*time.Second {
		step = 15 * time.Second
	}
	return step.Truncate(time.Second)
}

// GraphData is kafbat getGraphData: the Prometheus HTTP API response as is.
func (s *Service) GraphData(ctx context.Context, req MetricsRequest) (json.RawMessage, error) {
	entry, err := s.metricsEntry(req.ConnectionID)
	if err != nil {
		return nil, err
	}
	if entry.profile.Metrics == nil || entry.profile.Metrics.Prometheus == nil {
		return nil, &InvalidParamsError{Msg: "No prometheus store is configured in metrics_config"}
	}
	var graph *GraphDescription
	for i := range predefinedGraphs {
		if predefinedGraphs[i].ID == req.ID {
			graph = &predefinedGraphs[i]
		}
	}
	if graph == nil {
		return nil, &InvalidParamsError{Msg: "Unknown graph id"}
	}
	query, err := renderGraphQuery(*graph, metricsClusterLabel(entry.profile), req.Parameters)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	to, err := parseGraphTime(req.To, now)
	if err != nil {
		return nil, err
	}
	form := url.Values{"query": {query}}
	path := "/api/v1/query"
	if graph.Type == "range" {
		from, err := parseGraphTime(req.From, to.Add(-7*24*time.Hour))
		if err != nil {
			return nil, err
		}
		if !from.Before(to) || to.Sub(from) > 366*24*time.Hour {
			return nil, &InvalidParamsError{Msg: "from must be before to and the range at most one year"}
		}
		path = "/api/v1/query_range"
		form.Set("start", strconv.FormatInt(from.Unix(), 10))
		form.Set("end", strconv.FormatInt(to.Unix(), 10))
		form.Set("step", strconv.FormatInt(int64(graphStep(from, to).Seconds()), 10))
	} else {
		form.Set("time", strconv.FormatInt(to.Unix(), 10))
	}
	p := entry.profile.Metrics.Prometheus
	client, err := entry.metricsClient("prometheus", p.URL, p.Auth)
	if err != nil {
		return nil, err
	}
	defer client.http.CloseIdleConnections()
	qctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	raw, err := client.rawRequest(qctx, "POST", path, "application/x-www-form-urlencoded", []byte(form.Encode()))
	var httpErr *connectHTTPError
	// Prometheus answers bad queries with 400/422 and a JSON error body:
	// pass that through like kafbat does.
	if err != nil && !(errors.As(err, &httpErr) && (httpErr.status == 400 || httpErr.status == 422) && json.Valid(raw)) {
		return nil, err
	}
	if !json.Valid(raw) {
		return nil, errors.New("metrics prometheus returned invalid JSON")
	}
	return raw, nil
}
