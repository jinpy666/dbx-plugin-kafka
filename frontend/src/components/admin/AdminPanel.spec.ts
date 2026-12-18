// @vitest-environment happy-dom
// AdminPanel 组件测试（Kafbat parity 管理面）：集群概览渲染、Topic 工具的
// 重建确认门、ACL CSV 预览 → 应用、配额新增载荷、消费延迟删除确认、
// 只读连接下写按钮禁用。
import { beforeEach, describe, expect, it, vi } from "vitest";
import { flushPromises, mount } from "@vue/test-utils";
import AdminPanel from "./AdminPanel.vue";
import { setKafkaConnectionId, type KafkaTopic } from "../../lib/api";
import { t } from "../../lib/i18n";

const invokeMock = vi.fn();

function installBridge(routes: Record<string, unknown>) {
  invokeMock.mockReset();
  invokeMock.mockImplementation(async (method: string, params?: unknown) => {
    if (method in routes) {
      const result = routes[method];
      return typeof result === "function" ? (result as (p: unknown) => unknown)(params) : result;
    }
    throw new Error(`unhandled method: ${method}`);
  });
  (window as unknown as { dbxPlugin: unknown }).dbxPlugin = { invoke: invokeMock };
}

const stats = {
  clusterId: "c-1", controller: 1, brokerCount: 1, topicCount: 2, internalTopicCount: 1, partitionCount: 6,
  onlinePartitionCount: 5, offlinePartitionCount: 1, underReplicatedPartitions: 2, replicaCount: 6, inSyncReplicaCount: 4, outOfSyncReplicaCount: 2,
  brokers: [{ nodeId: 1, host: "b1", port: 9092, controller: true, leaders: 5, replicas: 6, outOfSync: 2, leaderSkew: 0, replicaSkew: 0 }],
};

const baseRoutes = {
  "kafka/cluster/stats": stats,
  "kafka/brokers/logdirs": { logDirs: [] },
  "kafka/brokers/config": { entries: [{ name: "log.retention.ms", value: "1000", source: "DYNAMIC_BROKER_CONFIG" }] },
};

const topics: KafkaTopic[] = [
  { name: "orders", partitionCount: 3, replicationFactor: 1 },
  { name: "payments", partitionCount: 1, replicationFactor: 1 },
];

function mountPanel(props: Partial<{ canWrite: boolean; canDelete: boolean; requestedTopic: string }> = {}) {
  return mount(AdminPanel, {
    props: { topics, canWrite: true, canDelete: true, ...props },
    global: { stubs: { teleport: true } },
  });
}

async function openSection(wrapper: ReturnType<typeof mountPanel>, label: string) {
  const button = wrapper.findAll(".admin-tabs button").find((b) => b.text() === label);
  if (!button) throw new Error(`no tab ${label}`);
  await button.trigger("click");
  await flushPromises();
}

beforeEach(() => {
  localStorage.clear();
  setKafkaConnectionId("conn-test");
});

describe("AdminPanel", () => {
  it("renders cluster stats and broker distribution", async () => {
    installBridge(baseRoutes);
    const wrapper = mountPanel();
    await flushPromises();
    expect(wrapper.text()).toContain("c-1");
    expect(wrapper.find(".admin-stat.is-bad").text()).toContain("1");
    expect(wrapper.text()).toContain("log.retention.ms");
    expect(wrapper.text()).toContain(t("admin.cluster.reset"));
  });

  it("alters broker config through the inline editor", async () => {
    installBridge({ ...baseRoutes, "kafka/brokers/config/alter": { success: true } });
    const wrapper = mountPanel();
    await flushPromises();
    const edit = wrapper.findAll("button").find((b) => b.text() === t("admin.cluster.edit"))!;
    await edit.trigger("click");
    const input = wrapper.find(".admin-table input");
    await input.setValue("2000");
    await wrapper.findAll("button").find((b) => b.text() === t("save"))!.trigger("click");
    await flushPromises();
    expect(invokeMock).toHaveBeenCalledWith("kafka/brokers/config/alter", { connectionId: "conn-test", brokerId: 1, name: "log.retention.ms", value: "2000" });
    expect(wrapper.emitted("notify")?.[0]).toEqual([t("admin.cluster.configSaved")]);
  });

  it("requires the exact topic name before recreating", async () => {
    installBridge({ ...baseRoutes, "kafka/topics/recreate": { topic: "orders", partitions: 3, replicationFactor: 1, config: {} } });
    const wrapper = mountPanel({ requestedTopic: "orders" });
    await flushPromises();
    await wrapper.findAll(".admin-subtabs button").find((b) => b.text() === t("admin.topic.recreate"))!.trigger("click");
    const button = wrapper.find("button.danger-button");
    expect(button.attributes("disabled")).toBeDefined();
    await wrapper.find("input.mono").setValue("orders");
    expect(button.attributes("disabled")).toBeUndefined();
    await button.trigger("click");
    await flushPromises();
    expect(invokeMock).toHaveBeenCalledWith("kafka/topics/recreate", { connectionId: "conn-test", topic: "orders", confirmTopic: "orders" }, { timeoutMs: 60000 });
    expect(wrapper.emitted("topics-changed")).toBeTruthy();
  });

  it("previews then applies an ACL CSV sync", async () => {
    const plan = { toAdd: [{ principal: "User:a", resourceType: "TOPIC", patternType: "LITERAL", resourceName: "t", operation: "READ", permission: "ALLOW", host: "*" }], toDelete: [], applied: false, errors: [] };
    installBridge({ ...baseRoutes, "kafka/acls/csv/sync": (p: { dryRun: boolean }) => ({ ...plan, applied: !p.dryRun }) });
    const wrapper = mountPanel();
    await openSection(wrapper, t("admin.sections.acl"));
    await wrapper.findAll(".admin-subtabs button").find((b) => b.text() === t("admin.acl.csv"))!.trigger("click");
    await wrapper.find("textarea").setValue("User:a,TOPIC,LITERAL,t,READ,ALLOW,*");
    const apply = () => wrapper.findAll("button").find((b) => b.text() === t("admin.acl.apply"))!;
    expect(apply().attributes("disabled")).toBeDefined();
    await wrapper.findAll("button").find((b) => b.text() === t("admin.acl.dryRun"))!.trigger("click");
    await flushPromises();
    expect(wrapper.text()).toContain(t("admin.acl.toAdd", { count: 1 }));
    expect(apply().attributes("disabled")).toBeUndefined();
    await apply().trigger("click");
    await flushPromises();
    expect(invokeMock).toHaveBeenLastCalledWith("kafka/acls/csv/sync", { connectionId: "conn-test", content: "User:a,TOPIC,LITERAL,t,READ,ALLOW,*", dryRun: false });
    expect(wrapper.emitted("notify")?.at(-1)).toEqual([t("admin.acl.synced")]);
  });

  it("creates a quota with numeric values only", async () => {
    installBridge({ ...baseRoutes, "kafka/quotas/list": { quotas: [] }, "kafka/quotas/upsert": { success: true } });
    const wrapper = mountPanel();
    await openSection(wrapper, t("admin.sections.quotas"));
    await wrapper.findAll("button").find((b) => b.text().includes(t("admin.quota.add")))!.trigger("click");
    const modal = wrapper.find(".modal");
    await modal.findAll(".settings-field input")[0].setValue("alice");
    await modal.find(".attr-row input[type=number]").setValue("2048");
    await modal.findAll("button").find((b) => b.text() === t("save"))!.trigger("click");
    await flushPromises();
    expect(invokeMock).toHaveBeenCalledWith("kafka/quotas/upsert", { connectionId: "conn-test", user: "alice", quotas: { producer_byte_rate: 2048 } });
    // broker 传播是异步的：保存后不立即重查，表格先显示刚写入的值。
    expect(invokeMock.mock.calls.filter(([method]) => method === "kafka/quotas/list")).toHaveLength(1);
    expect(wrapper.text()).toContain("alice");
    expect(wrapper.text()).toContain("2048");
  });

  it("confirms group name before deleting offsets", async () => {
    installBridge({
      ...baseRoutes,
      "kafka/groups/lag": { groups: [{ group: "g1", state: "Empty", coordinator: 1, members: 0, topics: ["orders"], lag: 3 }] },
      "kafka/groups/offsets/delete": { rows: [{ partition: 0, ok: true }] },
    });
    const wrapper = mountPanel();
    await openSection(wrapper, t("admin.sections.lag"));
    await wrapper.find(`button[title="${t("admin.lag.deleteOffsets")}"]`).trigger("click");
    const confirm = () => wrapper.find(".modal button.danger-button");
    expect(confirm().attributes("disabled")).toBeDefined();
    await wrapper.find(".modal .settings-field input").setValue("g1");
    expect(confirm().attributes("disabled")).toBeUndefined();
    await confirm().trigger("click");
    await flushPromises();
    expect(invokeMock).toHaveBeenCalledWith("kafka/groups/offsets/delete", { connectionId: "conn-test", group: "g1", topic: "orders", confirmGroup: "g1" });
  });

  it("disables write actions on read-only connections", async () => {
    installBridge({ ...baseRoutes, "kafka/quotas/list": { quotas: [] } });
    const wrapper = mountPanel({ canWrite: false, canDelete: false });
    await flushPromises();
    expect(wrapper.text()).toContain(t("admin.common.readOnlyHint"));
    expect(wrapper.findAll("button").some((b) => b.text() === t("admin.cluster.edit"))).toBe(false);
    await openSection(wrapper, t("admin.sections.quotas"));
    const add = wrapper.findAll("button").find((b) => b.text().includes(t("admin.quota.add")))!;
    expect(add.attributes("disabled")).toBeDefined();
  });
});
