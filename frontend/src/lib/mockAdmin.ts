// Dev host fixture for the Kafbat parity admin surface（kafka/cluster/stats 等）。
// 只服务 mock.html 走查与组件单测；写门禁由 mockDbxHost.guardWrite 统一施加。
import type { AnalysisStatus, ClientQuota, GroupLagSummary, KafkaAcl } from "./api";

const quotas: ClientQuota[] = [{ user: "app", quotas: { producer_byte_rate: 1048576 } }];
const acls: KafkaAcl[] = [
  { principal: "User:app", resourceType: "TOPIC", patternType: "LITERAL", resourceName: "orders", operation: "READ", permission: "ALLOW", host: "*" },
];
const groups: GroupLagSummary[] = [
  { group: "orders-service", state: "Stable", coordinator: 1, members: 2, topics: ["orders"], lag: 42 },
  { group: "audit", state: "Empty", coordinator: 2, members: 0, topics: ["orders", "payments"], lag: 0 },
];
const analyses = new Map<string, AnalysisStatus>();

function line(acl: KafkaAcl) {
  return [acl.principal, acl.resourceType, acl.patternType, acl.resourceName, acl.operation, acl.permission, acl.host].join(",");
}

function parseCsv(content: string): KafkaAcl[] {
  return content
    .split(/\r?\n/)
    .map((row) => row.trim())
    .filter((row, index) => row && !(index === 0 && row.replace(/ /g, "").toLowerCase().startsWith("principal,")))
    .map((row) => {
      const [principal, resourceType, patternType, resourceName, operation, permission, host] = row.split(",").map((cell) => cell.trim());
      if (!host) throw new Error("Invalid ACL CSV line (fixture)");
      return { principal, resourceType: resourceType.toUpperCase(), patternType: patternType.toUpperCase(), resourceName, operation: operation.toUpperCase(), permission: permission.toUpperCase(), host };
    });
}

export const ADMIN_WRITE_METHODS = new Set([
  "kafka/topics/clone", "kafka/topics/recreate", "kafka/topics/replication/update", "kafka/groups/offsets/delete",
  "kafka/brokers/config/alter", "kafka/brokers/logdirs/move", "kafka/quotas/upsert",
]);
export const ADMIN_CRITICAL_METHODS = new Set(["kafka/topics/recreate", "kafka/groups/offsets/delete"]);

export function isAdminMethod(method: string): boolean {
  return [
    "kafka/cluster/stats", "kafka/topics/clone", "kafka/topics/recreate", "kafka/topics/replication/update", "kafka/topics/producers/list",
    "kafka/topics/groups", "kafka/topics/analysis/start", "kafka/topics/analysis/status", "kafka/topics/analysis/cancel", "kafka/groups/lag",
    "kafka/groups/offsets/delete", "kafka/brokers/config/alter", "kafka/brokers/logdirs", "kafka/brokers/logdirs/move",
    "kafka/acls/template/create", "kafka/acls/csv/export", "kafka/acls/csv/sync", "kafka/quotas/list", "kafka/quotas/upsert",
  ].includes(method);
}

export function mockAdmin(method: string, input: Record<string, unknown>, topicNames: string[]): unknown {
  const topic = String(input.topic ?? "");
  switch (method) {
    case "kafka/cluster/stats":
      return {
        clusterId: "fixture-cluster", controller: 1, brokerCount: 2, topicCount: topicNames.length, internalTopicCount: 1,
        partitionCount: topicNames.length * 3, onlinePartitionCount: topicNames.length * 3, offlinePartitionCount: 0, underReplicatedPartitions: 0,
        replicaCount: topicNames.length * 3, inSyncReplicaCount: topicNames.length * 3, outOfSyncReplicaCount: 0,
        brokers: [
          { nodeId: 1, host: "dbx-kafka-test", port: 9092, rack: "rack-a", controller: true, leaders: 5, replicas: 5, outOfSync: 0, leaderSkew: 0, replicaSkew: 0 },
          { nodeId: 2, host: "dbx-kafka-test-2", port: 9092, rack: "rack-b", leaders: 5, replicas: 5, outOfSync: 0, leaderSkew: 0, replicaSkew: 0 },
        ],
      };
    case "kafka/topics/clone":
      return { topic: String(input.newTopic ?? ""), partitions: Number(input.partitions ?? 3), replicationFactor: Number(input.replicationFactor ?? 1), config: {} };
    case "kafka/topics/recreate":
      return { topic, partitions: 3, replicationFactor: 1, config: {} };
    case "kafka/topics/replication/update":
      return { topic, replicationFactor: Number(input.replicationFactor), assignments: [0, 1, 2].map((partition) => ({ partition, replicas: [1, 2].slice(0, Number(input.replicationFactor)) })) };
    case "kafka/topics/producers/list":
      return { producers: [{ partition: 0, leader: 1, producerId: 1000, producerEpoch: 0, lastSequence: 41, lastTimestamp: Date.now() - 60_000, coordinatorEpoch: -1, currentTxnStartOffset: -1 }], errors: [] };
    case "kafka/topics/groups":
      return { groups: groups.filter((group) => group.topics.includes(topic)) };
    case "kafka/groups/lag":
      return { groups: structuredClone(groups) };
    case "kafka/groups/offsets/delete":
      return { rows: [0, 1, 2].map((partition) => ({ partition, ok: true })) };
    case "kafka/topics/analysis/start": {
      const now = Date.now();
      const size = { sum: 3000, min: 10, max: 200, avg: 30, p50: 25, p75: 40, p95: 120, p99: 190, p999: 200, samples: 100 };
      const total = { totalMessages: 100, minOffset: 0, maxOffset: 99, minTimestamp: now - 7_200_000, maxTimestamp: now, nullKeys: 3, nullValues: 0, approxUniqKeys: 20, approxUniqValues: 97, keySize: { ...size, sum: 800, avg: 8 }, valueSize: size, hourlyCounts: [{ hourStart: now - 7_200_000, count: 40 }, { hourStart: now - 3_600_000, count: 60 }] };
      const status: AnalysisStatus = { topic, state: "completed", scanned: 100, total: 100, percent: 100, startedAt: now, finishedAt: now, result: { total, partitions: [{ ...total, partition: 0, hourlyCounts: undefined }] } };
      analyses.set(topic, status);
      return status;
    }
    case "kafka/topics/analysis/status":
      return analyses.get(topic) ?? { topic, state: "none", scanned: 0, total: 0, percent: 0 };
    case "kafka/topics/analysis/cancel":
      return analyses.get(topic) ?? { topic, state: "none", scanned: 0, total: 0, percent: 0 };
    case "kafka/brokers/config/alter":
    case "kafka/brokers/logdirs/move":
      return { success: true };
    case "kafka/brokers/logdirs":
      return {
        logDirs: [
          { broker: 1, dir: "/var/lib/kafka/data", size: 10_485_760, totalBytes: 107_374_182_400, usableBytes: 64_424_509_440, topics: topicNames.slice(0, 3).map((name) => ({ topic: name, size: 3_495_253, partitions: [{ partition: 0, size: 3_495_253, offsetLag: 0 }] })) },
          { broker: 1, dir: "/var/lib/kafka/data2", size: 0, totalBytes: 107_374_182_400, usableBytes: 107_374_182_400, topics: [] },
        ],
      };
    case "kafka/acls/template/create": {
      const principal = String(input.principal ?? "");
      const topics = (input.topics as string[] | undefined) ?? [];
      const out = topics.flatMap((name) => ["READ", "DESCRIBE"].map((operation) => ({ principal, resourceType: "TOPIC", patternType: "LITERAL", resourceName: name, operation, permission: "ALLOW", host: String(input.host ?? "*") })));
      if (!input.dryRun) acls.push(...out);
      return { acls: out, applied: !input.dryRun, errors: [] };
    }
    case "kafka/acls/csv/export":
      return { content: ["Principal,ResourceType,PatternType,ResourceName,Operation,PermissionType,Host", ...acls.map(line)].join("\n") + "\n", filename: "acls.csv", count: acls.length };
    case "kafka/acls/csv/sync": {
      const desired = parseCsv(String(input.content ?? ""));
      const want = new Set(desired.map(line));
      const have = new Set(acls.map(line));
      const toAdd = desired.filter((acl) => !have.has(line(acl)));
      const toDelete = acls.filter((acl) => !want.has(line(acl)));
      if (!input.dryRun) {
        acls.splice(0, acls.length, ...desired);
      }
      return { toAdd, toDelete, applied: !input.dryRun && (toAdd.length > 0 || toDelete.length > 0), errors: [] };
    }
    case "kafka/quotas/list":
      return { quotas: structuredClone(quotas) };
    case "kafka/quotas/upsert": {
      const key = (q: { user?: string; clientId?: string; ip?: string }) => `${q.user ?? ""}|${q.clientId ?? ""}|${q.ip ?? ""}`;
      const entity = { user: input.user as string | undefined, clientId: input.clientId as string | undefined, ip: input.ip as string | undefined };
      const values = (input.quotas ?? {}) as Record<string, number>;
      const index = quotas.findIndex((q) => key(q) === key(entity));
      if (index >= 0) quotas.splice(index, 1);
      if (Object.keys(values).length) quotas.push({ ...entity, quotas: values });
      return { success: true };
    }
    default:
      throw new Error("Unknown admin method (fixture)");
  }
}
