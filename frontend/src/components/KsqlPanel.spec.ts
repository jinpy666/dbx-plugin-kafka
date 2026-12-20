// @vitest-environment happy-dom
import { beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import KsqlPanel from "./KsqlPanel.vue";
import { setKafkaConnectionId } from "../lib/api";
import { setWorkbenchLocale } from "../lib/i18n";

const invoke = vi.fn();
function mountPanel(canWrite = true, canDelete = true) {
  return mount(KsqlPanel, { props: { canWrite, canDelete } });
}
beforeEach(() => {
  setWorkbenchLocale("en"); setKafkaConnectionId("test");
  invoke.mockReset();
  invoke.mockImplementation(async (method: string, params: Record<string, unknown>) => {
    switch (method) {
      case "kafka/ksql/servers/list": return { servers: [{ name: "local", url: "http://localhost:8088" }] };
      case "kafka/ksql/info": return { version: "0.29.0", kafkaClusterId: "kc", ksqlServiceId: "default_", serverStatus: "RUNNING" };
      case "kafka/ksql/streams/list": return { streams: [{ name: "ORDERS", topic: "orders", keyFormat: "KAFKA", valueFormat: "JSON" }] };
      case "kafka/ksql/tables/list": return { tables: [{ name: "TOTALS", topic: "TOTALS", keyFormat: "KAFKA", valueFormat: "JSON", isWindowed: true }] };
      case "kafka/ksql/execute": return String(params.ksql).startsWith("SELECT")
        ? { kind: "query", statement: "SELECT", truncated: true, durationMs: 5, tables: [{ header: "Row", columnNames: ["`ID` INT", "`S` STRUCT<`A` INT>"], values: [[1, { A: 2 }]] }] }
        : { kind: "statement", statement: "CREATE", truncated: false, durationMs: 3, tables: [{ header: "Status", columnNames: ["status", "message"], values: [["SUCCESS", "Stream created"]] }] };
      default: throw new Error(`unexpected ${method}`);
    }
  });
  window.dbxPlugin = { invoke } as unknown as DbxPluginApi;
});

describe("ksqlDB", () => {
  it("shows server info and renders query result tables", async () => {
    const panel = mountPanel(); await flushPromises();
    expect(panel.get("[data-testid=ksql-info]").text()).toContain("0.29.0");
    await panel.get("[data-testid=ksql-statement]").setValue("SELECT * FROM ORDERS EMIT CHANGES;");
    await panel.get("[data-testid=ksql-properties]").setValue('{"auto.offset.reset":"earliest"}');
    await panel.get("[data-action=execute]").trigger("click"); await flushPromises();
    const call = invoke.mock.calls.find(([method]) => method === "kafka/ksql/execute")!;
    expect(call[1]).toMatchObject({ server: "local", ksql: "SELECT * FROM ORDERS EMIT CHANGES;", streamsProperties: { "auto.offset.reset": "earliest" }, maxRows: 100, timeoutMs: 15000 });
    const result = panel.get("[data-testid=ksql-result]");
    expect(result.text()).toContain("`S` STRUCT<`A` INT>");
    expect(result.text()).toContain('{"A":2}');
    expect(panel.find("[data-testid=ksql-truncated]").exists()).toBe(true);
  });

  it("blocks writes on read-only connections and invalid properties", async () => {
    const panel = mountPanel(false, false); await flushPromises();
    await panel.get("[data-testid=ksql-statement]").setValue("CREATE STREAM S (ID INT) WITH (KAFKA_TOPIC='s', VALUE_FORMAT='JSON');");
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeDefined();
    expect(panel.get("[data-testid=ksql-blocked]").text()).toContain("read-only");
    await panel.get("[data-testid=ksql-statement]").setValue("SHOW STREAMS;");
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeUndefined();
    await panel.get("[data-testid=ksql-properties]").setValue('{"a": 1}');
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeDefined();
  });

  it("requires the typed object name before DROP", async () => {
    const panel = mountPanel(true, true); await flushPromises();
    await panel.get("[data-testid=ksql-statement]").setValue("DROP STREAM IF EXISTS `ORDERS` DELETE TOPIC;");
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeDefined();
    await panel.get("[data-testid=ksql-confirm]").setValue("ORDERS");
    await panel.get("[data-action=execute]").trigger("click"); await flushPromises();
    expect(invoke.mock.calls.find(([method]) => method === "kafka/ksql/execute")![1]).toMatchObject({ confirmTarget: "ORDERS" });
    const noDelete = mountPanel(true, false); await flushPromises();
    await noDelete.get("[data-testid=ksql-statement]").setValue("TERMINATE CTAS_1;");
    expect(noDelete.get("[data-testid=ksql-blocked]").text()).toContain("DROP and TERMINATE");
  });

  it("confirms TERMINATE QUERY by the query id, never by the constant word QUERY", async () => {
    const panel = mountPanel(true, true); await flushPromises();
    await panel.get("[data-testid=ksql-statement]").setValue("TERMINATE QUERY CTAS_1;");
    // The prompt names the concrete query; the modifier alone does not open the gate.
    expect(panel.get("[data-testid=ksql-confirm]").element.closest("label")!.textContent).toContain("Type CTAS_1 to confirm TERMINATE");
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeDefined();
    await panel.get("[data-testid=ksql-confirm]").setValue("QUERY");
    expect(panel.get("[data-action=execute]").attributes("disabled")).toBeDefined();
    await panel.get("[data-testid=ksql-confirm]").setValue("CTAS_1");
    await panel.get("[data-action=execute]").trigger("click"); await flushPromises();
    expect(invoke.mock.calls.find(([method]) => method === "kafka/ksql/execute")![1]).toMatchObject({ ksql: "TERMINATE QUERY CTAS_1;", confirmTarget: "CTAS_1" });
  });

  it("lists streams and tables and prefills a query", async () => {
    const panel = mountPanel(); await flushPromises();
    await panel.get("[data-view=tables]").trigger("click"); await flushPromises();
    expect(panel.get("[data-testid=ksql-sources]").text()).toContain("TOTALS");
    await panel.get("[data-view=streams]").trigger("click"); await flushPromises();
    const sources = panel.get("[data-testid=ksql-sources]");
    expect(sources.text()).toContain("ORDERS");
    await sources.get("[data-action=query-source]").trigger("click");
    expect((panel.get("[data-testid=ksql-statement]").element as HTMLTextAreaElement).value).toBe("SELECT * FROM `ORDERS` EMIT CHANGES;");
  });
});
