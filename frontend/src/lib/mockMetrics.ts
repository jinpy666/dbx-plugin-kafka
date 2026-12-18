import type { BrokerMetrics, GraphDescription, MetricSample, PrometheusQueryResponse } from "./api";

// Metrics fixture for the visual mock host: inferred metrics, one scraped
// broker, kafbat's predefined graphs and a fake Prometheus range result.
const graphs: GraphDescription[] = [
  { id: "broker_bytes_disk_ts", type: "range", defaultPeriod: "P7D", parameters: [] },
  { id: "broker_bytes_disk", type: "instant", parameters: [] },
  { id: "kafka_topic_partition_current_offset", type: "instant", parameters: [] },
  { id: "kafka_topic_partition_current_offset_per_topic_ts", type: "range", defaultPeriod: "P7D", parameters: [{ name: "topic" }] },
];

function inferred(topics: string[]): MetricSample[] {
  const out: MetricSample[] = [{ name: "broker_count", value: 2 }, { name: "topic_count", value: topics.length }];
  for (const id of ["1", "2"]) out.push({ name: "broker_bytes_disk", labels: { node_id: id }, value: 1048576 * Number(id) });
  for (const topic of topics) {
    out.push({ name: "kafka_topic_partitions", labels: { topic }, value: 1 });
    out.push({ name: "kafka_topic_partition_next_offset", labels: { topic, partition: "0" }, value: 42 });
  }
  return out;
}

export function mockMetrics(method: string, input: Record<string, unknown>, topics: string[]): unknown {
  switch (method) {
    case "kafka/metrics/settings": return {
      scrape: { type: "prometheus", port: 9404, path: "/metrics" }, prometheus: { url: "http://localhost:9090" },
      pushgateway: { url: "http://localhost:9091", job: "kafbat" }, clusterLabel: "visual",
    };
    case "kafka/metrics/cluster": return { metrics: inferred(topics), collectedAt: Date.now() };
    case "kafka/metrics/broker": return {
      brokerId: Number(input.brokerId ?? 1), segmentSize: 1048576, segmentCount: 12, bytesInPerSec: 2048, bytesOutPerSec: 1024, scraped: true,
      metrics: [
        { name: "kafka_server_BrokerTopicMetrics_FifteenMinuteRate", labels: { name: "BytesInPerSec" }, value: 2048 },
        { name: "kafka_server_BrokerTopicMetrics_FifteenMinuteRate", labels: { name: "BytesOutPerSec" }, value: 1024 },
        { name: "jvm_memory_bytes_used", labels: { area: "heap" }, value: 268435456 },
      ],
    } satisfies BrokerMetrics;
    case "kafka/metrics/export": {
      const samples = inferred(topics);
      return { text: samples.map(s => `${s.name}${s.labels ? `{${Object.entries(s.labels).map(([k, v]) => `${k}="${v}"`).join(",")}}` : ""} ${s.value}`).join("\n") + "\n", count: samples.length, warnings: [] };
    }
    case "kafka/metrics/push": return { success: true, pushed: inferred(topics).length, warnings: [] };
    case "kafka/metrics/graphs/list": return { graphs };
    case "kafka/metrics/graphs/data": {
      const graph = graphs.find(item => item.id === input.id);
      if (!graph) throw new Error("Unknown graph id (fixture)");
      const now = Math.floor(Date.now() / 1000);
      if (graph.type === "instant") {
        return { status: "success", data: { resultType: "vector", result: [{ metric: { node_id: "1" }, value: [now, "1048576"] }, { metric: { node_id: "2" }, value: [now, "2097152"] }] } } satisfies PrometheusQueryResponse;
      }
      const values = (base: number) => Array.from({ length: 24 }, (_, i): [number, string] => [now - (23 - i) * 3600, String(base + i * 1000)]);
      return { status: "success", data: { resultType: "matrix", result: [{ metric: { node_id: "1" }, values: values(10000) }, { metric: { node_id: "2" }, values: values(5000) }] } } satisfies PrometheusQueryResponse;
    }
    default: throw new Error(`unknown metrics method: ${method} (fixture)`);
  }
}
