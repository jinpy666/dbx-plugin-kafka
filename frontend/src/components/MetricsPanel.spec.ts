// @vitest-environment happy-dom
import { beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import MetricsPanel from "./MetricsPanel.vue";
import { setKafkaConnectionId } from "../lib/api";
import { setWorkbenchLocale } from "../lib/i18n";
import { mockMetrics } from "../lib/mockMetrics";

const invoke = vi.fn();
const saveFile = vi.fn();
let configured = true;
beforeEach(() => {
  setWorkbenchLocale("en"); setKafkaConnectionId("test");
  configured = true;
  invoke.mockReset(); saveFile.mockReset();
  saveFile.mockResolvedValue({ path: "/tmp/kafka-metrics.prom" });
  invoke.mockImplementation(async (method: string, params: Record<string, unknown>) => {
    if (method === "kafka/brokers/list") return { brokers: [{ nodeId: 1, host: "b1", port: 9092 }, { nodeId: 2, host: "b2", port: 9092 }] };
    if (!configured && method === "kafka/metrics/settings") return { scrape: null, prometheus: null, pushgateway: null, clusterLabel: "" };
    if (!configured && method === "kafka/metrics/graphs/list") return { graphs: [] };
    if (method === "kafka/metrics/graphs/data" && (params.parameters as Record<string, string>)?.topic === "BROKEN") return { status: "error", errorType: "bad_data", error: "parse error" };
    return mockMetrics(method, params, ["orders", "audit"]);
  });
  window.dbxPlugin = { invoke, saveFile } as unknown as DbxPluginApi;
});

describe("Metrics", () => {
  it("lists inferred cluster metrics with filters, export and push", async () => {
    const panel = mount(MetricsPanel); await flushPromises();
    expect(panel.get("[data-testid=metrics-configured]").text()).toContain("http://localhost:9090");
    const table = () => panel.get("[data-testid=metrics-table]");
    expect(table().text()).toContain("broker_count");
    await panel.get("input").setValue('topic="audit"');
    expect(table().findAll("tbody tr")).toHaveLength(2);
    await panel.get("[data-action=export]").trigger("click"); await flushPromises();
    expect(saveFile).toHaveBeenCalledWith(expect.objectContaining({ fileName: "kafka-metrics.prom" }), expect.anything());
    await panel.get("[data-action=push]").trigger("click"); await flushPromises();
    expect(invoke).toHaveBeenCalledWith("kafka/metrics/push", expect.anything(), expect.anything());
    expect(panel.emitted("notify")?.flat()).toContain("Pushed 8 samples to the Pushgateway");
  });

  it("shows broker segment stats, IO rates and scraped metrics", async () => {
    const panel = mount(MetricsPanel); await flushPromises();
    await panel.get("[data-section=brokers]").trigger("click"); await flushPromises();
    expect(invoke).toHaveBeenCalledWith("kafka/metrics/broker", expect.objectContaining({ brokerId: 1 }));
    const stats = panel.get("[data-testid=broker-stats]").text();
    expect(stats).toContain("12");
    expect(stats).toContain("2");
    expect(panel.get("[data-testid=metrics-table]").text()).toContain("jvm_memory_bytes_used");
    await panel.get("select").setValue("2"); await flushPromises();
    expect(invoke).toHaveBeenCalledWith("kafka/metrics/broker", expect.objectContaining({ brokerId: 2 }));
  });

  it("draws range graphs, lists instant series and shows Prometheus errors", async () => {
    const panel = mount(MetricsPanel); await flushPromises();
    await panel.get("[data-section=graphs]").trigger("click"); await flushPromises();
    await panel.get("[data-action=load-graph]").trigger("click"); await flushPromises();
    const call = invoke.mock.calls.find(([method]) => method === "kafka/metrics/graphs/data")!;
    const range = Date.parse(call[1].to) - Date.parse(call[1].from);
    expect(range).toBe(7 * 86_400_000);
    expect(panel.findAll("[data-testid=graph-chart] path")).toHaveLength(2);
    await panel.get("[data-testid=graph-select]").setValue("broker_bytes_disk");
    await panel.get("[data-action=load-graph]").trigger("click"); await flushPromises();
    expect(panel.find("[data-testid=graph-chart]").exists()).toBe(false);
    expect(panel.get("[data-testid=graph-series]").text()).toContain("2097152");
    await panel.get("[data-testid=graph-select]").setValue("kafka_topic_partition_current_offset_per_topic_ts");
    await panel.get("[data-param=topic]").setValue("BROKEN");
    await panel.get("[data-action=load-graph]").trigger("click"); await flushPromises();
    expect(panel.text()).toContain("Prometheus error: parse error");
  });

  it("explains how to configure metrics when nothing is set", async () => {
    configured = false;
    const panel = mount(MetricsPanel); await flushPromises();
    expect(panel.text()).toContain("add metrics_config");
    expect(panel.find("[data-action=push]").exists()).toBe(false);
    await panel.get("[data-section=graphs]").trigger("click"); await flushPromises();
    expect(panel.text()).toContain("Add a prometheus entry");
  });
});
