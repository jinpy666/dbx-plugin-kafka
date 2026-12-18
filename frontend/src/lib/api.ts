/**
 * Sidecar call wrapper for the Kafka workbench.
 *
 * All `kafka/*` domain methods take only `connectionId` (the workbench never
 * receives credentials — the host drives `connection/test|connect|disconnect`
 * itself). The current connection id comes from the host context delivered
 * over `window.dbxPlugin`. Errors surface through `showError(cause)`.
 * 方法契约：IMPL_PLAN_DBX_KAFKA §5（新方法必须同步 PROTOCOL_KAFKA 文档）。
 */

export type OffsetStrategy = "latest" | "recent" | "earliest" | "committed" | "timestamp" | "offset";
export type IsolationLevel = "read_uncommitted" | "read_committed";
export type MatchMode = "contains" | "prefix" | "exact" | "regex";
export type DecodeMode = "none" | "base64";
export type Decompression = "none" | "gzip" | "lz4" | "zstd" | "snappy";
/** kafbat built-in SerDes (backend serde.go). */
export const SERDE_NAMES = ["string", "hex", "base64", "int32", "int64", "uint32", "uint64", "uuid", "msgpack", "protobuf-raw", "avro-embedded", "consumer-offsets"] as const;
export type SerdeName = (typeof SERDE_NAMES)[number];
export type Compression = "none" | "gzip" | "lz4" | "zstd" | "snappy";

/** 投递确认级别（Lane 2）：all（默认）| 1（仅 leader）；acks=0 后端不支持（同步 produce）。 */
export type ProduceAcks = "all" | "1";

export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  /** unix ms（sidecar JSON number）。 */
  timestamp: number;
  leaderEpoch?: number;
  /** UTF-8 安全预览（非法字节已替换），可能与原始字节不一致。 */
  key?: string;
  /** 恒完整的 key base64（valueBase64 同理保真，见 §5.3 二进制保真约定）。 */
  keyBase64?: string;
  valueText?: string;
  valueBase64?: string;
  headers?: Record<string, string>;
  committed?: boolean;
  decodeError?: string;
  truncated?: boolean;
  /** SR 解码挂载信息（consume/stream 附带；produce 挂载后回填）。 */
  schemaId?: number;
  schemaSubject?: string;
  schemaVersion?: number;
}

/** Schema Registry 解码挂载（consume/stream/produce 共用；version 省略 = latest）。
 *  Phase 3 F1：format 枚举随后端扩展为 avro|json|protobuf（前端仅透传/提示，
 *  PROTOBUF 前端生成与树视图不做，见 §12.2.5/12.2.7/12.6）。 */
export type SchemaFormat = "avro" | "json" | "protobuf";

export interface SchemaAttach {
  /** produce 必填；consume/stream 空串 = Subject「任意」，后端按消息内 schemaID 自动反查 subject/version。 */
  subject: string;
  version?: number;
  /** 空串 = 自动模式，由 SR 注册元数据的 schemaType 决定格式。 */
  format: SchemaFormat | "";
}

export interface FieldFilter {
  source: "value" | "key" | "header" | "topic" | "partition" | "offset" | "timestamp";
  path?: string;
  operator: "contains" | "prefix" | "exact" | "regex" | "exists" | "not_exists" | "gt" | "gte" | "lt" | "lte";
  value: string;
  /** 前端行开关；上线载荷中剥离（仅启用的行会携带）。 */
  enabled?: boolean;
}

export interface ConsumeParams {
  topic: string;
  groupId?: string;
  offsetStrategy: OffsetStrategy;
  offsetTime?: string;
  partitions?: number[];
  partitionOffsets?: Record<string, number>;
  limit?: number;
  timeoutMs?: number;
  maxScanRecords?: number;
  isolationLevel?: IsolationLevel;
  commit?: boolean;
  filter?: string;
  keyFilter?: string;
  valueFilter?: string;
  headerFilter?: string;
  matchMode?: MatchMode;
  fieldFilters?: FieldFilter[];
  /** kafbat-compatible CEL smart filter over `record` (key/value/headers/partition/offset/timestampMs). */
  celFilter?: string;
  timestampFrom?: number;
  timestampTo?: number;
  offsetFrom?: number;
  offsetTo?: number;
  decode?: DecodeMode;
  decompression?: Decompression;
  /** kafbat built-in SerDe for keys / values (default string; valueSerde excludes schema). */
  keySerde?: SerdeName;
  valueSerde?: SerdeName;
  /** SR 解码挂载（Phase 2；与 decode 内层解码可叠加，后端先 SR 再内层）。 */
  schema?: SchemaAttach;
  /** 本次消费的取消句柄（前端生成的 uuid）：配合 messagesConsumeCancel 提前中断扫描窗口。 */
  consumeId?: string;
}

export interface ConsumeResult {
  messages: KafkaMessage[];
  scanned: number;
  matched: number;
  limited: boolean;
  hasMore: boolean;
  /** 扫描窗口（timeoutMs）到点退出：hasMore 可能只是超时而非「还有更多」。 */
  timedOut?: boolean;
  /** 消费被 consume/cancel 提前中断：messages 为停止前的部分结果。 */
  cancelled?: boolean;
  /** 留存超后端字节预算（256MiB 兜底）：messages 为预算内子集，matched 计数完整。 */
  retentionTruncated?: boolean;
  /** Records the CEL smart filter could not evaluate (kafbat filterApplyErrors); they count as non-matching. */
  filterErrors?: number;
  /** The connection's data masking applied to this topic (keys and/or values are masked). */
  masked?: boolean;
  nextPartitionOffsets?: Record<string, number>;
}

export interface KafkaBroker {
  nodeId: number;
  host: string;
  port: number;
  rack?: string;
}

/** `kafka/brokers/list` 顶层返回；ZK 模式下带 `connectionSource=zookeeper`。 */
export interface BrokersListResult {
  brokers: KafkaBroker[];
  connectionSource?: "kafka" | "zookeeper" | string;
}

export interface ConfigEntry {
  name: string;
  value: string;
  source?: string;
  sensitive?: boolean;
  isDefault?: boolean;
}

// kafka/topics/config/alter 逐键结果（sidecar MutationResult）。
export interface ConfigAlterResult {
  topic: string;
  ok: boolean;
  error?: string;
}

// kafka/schema/test 探测结果（sidecar SchemaTestResult；未配置 SR 时方法
// 直接业务错，而非返回 ok=false）。
export interface SchemaTestResult {
  ok: boolean;
  version: string;
  compatibleFormats: string[];
  subjectCount?: number;
  provider: SchemaRegistryTestProvider;
}

export interface KafkaTopic {
  name: string;
  topicId?: string;
  isInternal?: boolean;
  partitionCount: number;
  replicationFactor: number;
  error?: string;
  /** F6-4 后端半件（Phase 3，旧 sidecar 可能缺省）：topic 级健康度与不健康分区数。 */
  isHealthy?: boolean;
  unhealthyPartitions?: number;
}

export interface TopicPartitionInfo {
  partition: number;
  leader: number;
  leaderEpoch?: number;
  replicas: number[];
  isr: number[];
  offlineReplicas: number[];
  isHealthy?: boolean;
}

export interface TopicOffsetRow {
  topic: string;
  partition: number;
  offset: number;
  timestamp?: number;
  leaderEpoch?: number;
}

export interface KafkaGroup {
  group: string;
  state?: string;
  protocolType?: string;
  coordinator?: number | string;
}

export interface GroupMember {
  memberId: string;
  instanceId?: string;
  clientId?: string;
  clientHost?: string;
  assignments?: Record<string, number[]>;
}

export interface GroupOffsetRow {
  topic: string;
  partition: number;
  startOffset?: number;
  endOffset?: number;
  committedOffset?: number | null;
  lag?: number;
}

// 与后端 GroupOffsetsListResult 对齐（kafka/groups/offsets/list）：
// hasCommitted 是结果级字段（组从未提交过 offset 时 false），不在行上
//（2026-09-28 评审 M-2：此前声明在行级，真实后端下「从未提交」警示失效）。
export interface GroupOffsetsList {
  rows: GroupOffsetRow[];
  totalLag?: number;
  hasCommitted: boolean;
}

export interface KafkaAcl {
  resourceType: string;
  resourceName: string;
  patternType?: string;
  principal: string;
  host?: string;
  operation: string;
  permission: string;
}

// acls/delete 回显的逐条删除结果（与后端 ACLBinding 对齐；error 非空 =
// 该条删除失败，计数时剔除，评审 M-4）。
export interface AclDeleteMatch {
  resourceType: string;
  resourceName: string;
  patternType?: string;
  principal: string;
  host?: string;
  operation: string;
  permission: string;
  error?: string;
}

export interface AclFilter {
  resourceType?: string;
  resourceName?: string;
  patternType?: string;
  principal?: string;
  host?: string;
  operation?: string;
  permission?: string;
}

export interface ProduceResult {
  partition: number;
  offset: number;
  timestamp?: number;
}

export interface StreamStatus {
  paused?: boolean;
  totalScanned?: number;
  totalMatched?: number;
  bufferSize?: number;
  partitionOffsets?: Record<string, number>;
}

// kafka/stream/list 行（后端 StreamStatus 全形：含会话身份字段）。
export interface StreamSessionSummary extends StreamStatus {
  sessionId: string;
  topic?: string;
}

export interface KafkaPreset {
  id: string;
  name: string;
  /**
   * 消费预设：序列化的 ConsumeParams（不含 topic，应用时回填当前选中 topic）。
   * 监控预设：附加 `type:"monitor"` 与 `monitor` 载荷（Phase 2，同一 store 复用）。
   */
  params: ConsumeParams & {
    type?: "consume" | "monitor";
    monitor?: MonitorPresetParams;
  };
}

/** MonitorPanel 监控方案（走 kafka/presets/*，type=monitor）。 */
export interface MonitorPresetParams {
  group: string;
  topics: string[];
  intervalSec: number;
  threshold: number;
}

export interface KafkaConnectionStatus {
  connectionId: string;
  /** 后端 KafkaConnectionStatus.Status（契约三态：connected | idle | error）。 */
  status: "connected" | "idle" | "error";
  /** 策略层只读门禁（表单 read_only ∥ 宿主 read_only），旧 sidecar 可能缺省。 */
  readOnly?: boolean;
  /** 删除类操作门禁（allow_delete 表单；read_only 下后端强制无效）。旧 sidecar 可能缺省。 */
  allowDelete?: boolean;
  /** 最近一次错误（后端字段名 error；旧字段名 lastError 从未由后端下发过）。 */
  error?: string;
  /** unix 毫秒时间戳（sidecar JSON number）。 */
  lastUsedAt?: number;
  /** Schema Registry 摘要（Phase 2；旧 sidecar 可能缺省 = 未启用）。
   *  Phase P：provider 标注当前 SR 提供方（confluent|glue；缺省按 confluent 处理）。 */
  schemaRegistry?: { enabled: boolean; url?: string; provider?: SchemaRegistryProvider };
  /** Kerberos/GSSAPI 摘要（Phase 2）。 */
  kerberos?: { enabled: boolean };
  /** 连接元数据来源（ZK 模式 = zookeeper）。 */
  connectionSource?: string;
  /** 粘贴 properties 导入摘要（Lane 3；仅计数+键名，值不透出；旧 sidecar 缺省 = 未使用导入）。 */
  propertiesImport?: {
    mapped: number;
    mappedKeys?: string[];
    ignored: number;
    ignoredKeys?: string[];
  };
}

// -- Schema Registry（Phase 2 冻结契约，方法与形状见任务书） -------------------------

/** Schema Registry 提供方（Phase P：kafka/schema/* 全族可选 registry 参数）。 */
export type SchemaRegistryProvider = "confluent" | "glue";
/** schema/test 探测结果（none = 该 registry 未配置/不可达）。 */
export type SchemaRegistryTestProvider = SchemaRegistryProvider | "none";

export interface SchemaSubject {
  subject: string;
  formats: string[];
  latestVersion?: number;
  compatibilityLevel?: string;
}

export interface SchemaVersionRow {
  version: number;
  id: number;
  format: string;
}

export interface SchemaReference {
  name?: string;
  subject?: string;
  version?: number;
  [key: string]: unknown;
}

export interface SchemaDetail {
  subject: string;
  version: number;
  id: number;
  /** 原始 schema 文本（JSON 序列化）。 */
  schema: string;
  format: string;
  references: SchemaReference[];
}

export interface SchemaDiffHunk {
  op: "add" | "remove" | "modify";
  path: string;
  before?: string;
  after?: string;
}

// 与后端 SchemaDiffSummary 对齐（kafka/schema/versions/compare）：summary
// 是结构化对象而非字符串（2026-09-28 评审 M-3：此前声明为 string，真实
// 后端下 diff 弹窗渲染出 "[object Object]"）。
export interface SchemaDiffSummary {
  added: number;
  removed: number;
  unchanged: number;
  beforeLines: number;
  afterLines: number;
}

export interface SchemaDiff {
  hunks: SchemaDiffHunk[];
  summary: SchemaDiffSummary;
}

export interface SchemaCompatibility {
  level: string;
  scope?: string;
}

export interface SchemaCompatibilityCheckResult {
  isCompatible: boolean;
  messages: string[];
}

export interface SchemaRegisterResult {
  id: number;
  version: number;
}

export type SchemaCompatibilityLevel =
  | "NONE"
  | "BACKWARD"
  | "BACKWARD_TRANSITIVE"
  | "FORWARD"
  | "FORWARD_TRANSITIVE"
  | "FULL"
  | "FULL_TRANSITIVE"
  // AWS Glue 兼容性枚举（provider=glue；NONE/DISABLED 语义与 Confluent NONE 不同，
  // 枚举原样透传展示，见 IMPL_PLAN Phase P 冻结契约）。
  | "DISABLED"
  | "BACKWARD_ALL"
  | "FORWARD_ALL"
  | "FULL_ALL";

/** Current connection id, injected by App.vue once the host context resolves. */
let currentConnectionId = "";

export function setKafkaConnectionId(connectionId: string) {
  currentConnectionId = String(connectionId || "");
}

export function getKafkaConnectionId(): string {
  return currentConnectionId;
}

function requireConnectionId(): string {
  if (!currentConnectionId) {
    throw new Error("Kafka connection context is not ready (missing connectionId)");
  }
  return currentConnectionId;
}

// params 放宽为 object（接口类型无 index signature，调用面更贴合方法契约），
// 组装载荷时收窄为记录展开。

/**
 * 前端默认 invoke 超时（断链自愈专项）：宿主 invoke 的 options.timeoutMs 管道
 * 存在但 mock 宿主/旧宿主可能忽略第三个参数，超时必须在本页强制执行，否则
 * 控制面调用（produce、stream 族）在宿主桥挂起时永久 pending 且无错误出口。
 * 调用点显式传入的 options.timeoutMs 优先（一次性消费的后端扫描窗由此接管）。
 */
export const KAFKA_INVOKE_DEFAULT_TIMEOUT_MS = 15_000;

// 一次性消费豁免（messagesConsume 不叠加前端默认超时）：该调用的时长边界由
// 后端扫描窗（params.timeoutMs，用户可配到数十秒）给出，取消语义由前端生成
// 的 consumeId + messagesConsumeCancel 提供（停止按钮返回 cancelled=true 的
// 部分结果）；前端再叠 15s 竞速会把合法长扫描误杀成错误，保持既有管道不动。
const INVOKE_TIMEOUT_EXEMPT_METHODS = new Set(["kafka/messages/consume"]);

/** Promise.race 超时竞速（页面强制执行）：落败 reject 带方法名的稳定措辞，
 *  供 lib/kafkaErrors.ts 的 friendlyKafkaError 映射成本地化可行动文案。 */
function withInvokeTimeout<T>(operation: Promise<T>, method: string, timeoutMs: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const timer = window.setTimeout(() => {
      if (settled) return;
      settled = true;
      reject(new Error(`Kafka invoke timed out after ${timeoutMs} ms (frontend guard): ${method}`));
    }, timeoutMs);
    Promise.resolve(operation).then(
      (value) => {
        if (settled) return;
        settled = true;
        window.clearTimeout(timer);
        resolve(value);
      },
      (cause: unknown) => {
        if (settled) return;
        settled = true;
        window.clearTimeout(timer);
        reject(cause);
      },
    );
  });
}

async function callKafka<T>(method: string, params: object = {}, options?: { timeoutMs?: number }): Promise<T> {
  const api = window.dbxPlugin;
  if (!api) throw new Error("DBX Host API unavailable");
  const invoke = (api.invoke ?? api.request).bind(api);
  const payload = { connectionId: requireConnectionId(), ...(params as Record<string, unknown>) };
  // 显式传入的超时走宿主管道原样透传；一次性消费豁免（见上）；其余统一接入
  // 前端默认竞速超时，控制面不裸奔。
  if (options?.timeoutMs !== undefined || INVOKE_TIMEOUT_EXEMPT_METHODS.has(method)) {
    return invoke<T>(method, payload, options);
  }
  return withInvokeTimeout(invoke<T>(method, payload), method, KAFKA_INVOKE_DEFAULT_TIMEOUT_MS);
}

// -- domain methods (§5.2 of IMPL_PLAN_DBX_KAFKA) -----------------------------


export interface FilterTestSample { filterCode: string; key?: string; value?: string; headers?: Record<string, string>; partition?: number; offset?: number; timestampMs?: number }
export interface FilterTestResult { result: boolean; error?: string }
export interface ConnectCluster { name: string; url: string; auth?: "none" | "basic" | "bearer" }
export interface ConnectTask { id: number; state: string; workerId: string; trace?: string }
export interface ConnectConnector {
  name: string; type?: string; state?: string; workerId?: string; trace?: string;
  tasks: ConnectTask[]; topics: string[]; consumerGroup?: string; connectorClass?: string; error?: string;
}
/** ksqlDB server settings (ksqldb_servers), same shape as Connect clusters. */
export interface KsqlServer { name: string; url: string; auth?: string }
export interface KsqlServerInfo { version: string; kafkaClusterId: string; ksqlServiceId: string; serverStatus: string }
/** kafbat KsqlResponseTable. */
export interface KsqlTable { header: string; columnNames: string[]; values: unknown[][]; error?: boolean }
export interface KsqlExecuteResult { kind: "query" | "statement"; statement: string; tables: KsqlTable[]; truncated: boolean; durationMs: number }
export interface KsqlExecuteOptions { streamsProperties?: Record<string, string>; maxRows?: number; timeoutMs?: number; confirmTarget?: string }
/** kafbat KsqlStreamDescription / KsqlTableDescription. */
export interface KsqlSource { name: string; topic: string; keyFormat: string; valueFormat: string; isWindowed?: boolean }
/** kafbat Metric; NaN / ±Inf arrive as strings. */
export interface MetricSample { name: string; labels?: Record<string, string>; value: number | string }
export interface MetricsSettings {
  scrape: { type: string; port: number; path?: string; ssl?: boolean } | null;
  prometheus: { url: string; clusterLabel?: string } | null;
  pushgateway: { url: string; job?: string } | null;
  clusterLabel: string;
}
/** kafbat BrokerMetrics plus IO rates (IoRatesMetricsScanner). */
export interface BrokerMetrics {
  brokerId: number; segmentSize?: number; segmentCount?: number; bytesInPerSec?: number; bytesOutPerSec?: number;
  metrics: MetricSample[]; scraped: boolean; error?: string;
}
export interface GraphDescription { id: string; type: "range" | "instant"; defaultPeriod?: string; parameters: Array<{ name: string }> }
export interface PrometheusSeries { metric: Record<string, string>; value?: [number, string]; values?: Array<[number, string]> }
/** Prometheus HTTP API response, passed through (kafbat PrometheusApiQueryResponse). */
export interface PrometheusQueryResponse {
  status: "success" | "error"; error?: string; errorType?: string; warnings?: string[];
  data?: { resultType: "matrix" | "vector" | "scalar" | "string"; result: PrometheusSeries[] | [number, string] };
}
/** kafka/connect/overview: kafbat getConnects(withStats) + getAllConnectors. */
export interface ConnectClusterOverview {
  name: string; url: string; version?: string; commit?: string; kafkaClusterId?: string;
  connectorsCount: number; failedConnectorsCount: number; tasksCount: number; failedTasksCount: number; error?: string;
}
export interface ConnectOverviewConnector extends ConnectConnector { cluster: string; tasksCount: number; failedTasksCount: number }
export interface ConnectPlugin { class: string; type: string; version: string }
export interface ConnectDefinition { name: string; type: string; required: boolean; default_value?: unknown; documentation?: string }
export interface ConnectValidation { errorCount: number; fields: Array<{ name: string; type: string; required: boolean; errorCount: number }> }
export interface ConnectOperationResult { success: boolean; supported: boolean; message?: string }
export type ConnectAction = "pause" | "resume" | "stop" | "restart" | "restart-all" | "restart-failed";

export const kafkaApi = {
  connectClusters() { return callKafka<{ clusters: ConnectCluster[] }>("kafka/connect/clusters/list"); },
  connectOverview() { return callKafka<{ clusters: ConnectClusterOverview[]; connectors: ConnectOverviewConnector[] }>("kafka/connect/overview"); },
  connectTest(cluster: string) { return callKafka<{ version: string; commit: string; kafkaClusterId: string }>("kafka/connect/test", { cluster }); },
  connectList(cluster: string) { return callKafka<{ connectors: ConnectConnector[] }>("kafka/connect/connectors/list", { cluster }); },
  connectGet(cluster: string, connector: string) { return callKafka<{ connector: ConnectConnector }>("kafka/connect/connectors/get", { cluster, connector }); },
  connectConfig(cluster: string, connector: string) { return callKafka<{ config: Record<string, string>; sensitiveKeys: string[] }>("kafka/connect/config/get", { cluster, connector }); },
  connectSave(cluster: string, connector: string, config: Record<string, string>) { return callKafka<ConnectOperationResult>("kafka/connect/config/set", { cluster, connector, config }); },
  connectPlugins(cluster: string) { return callKafka<{ plugins: ConnectPlugin[] }>("kafka/connect/plugins/list", { cluster }); },
  connectDefinitions(cluster: string, plugin: string) { return callKafka<{ definitions: ConnectDefinition[] }>("kafka/connect/plugins/config", { cluster, plugin }); },
  connectValidate(cluster: string, plugin: string, config: Record<string, string>, connector?: string) { return callKafka<ConnectValidation>("kafka/connect/config/validate", { cluster, plugin, config, ...(connector ? { connector } : {}) }); },
  connectCreate(cluster: string, connector: string, config: Record<string, string>) { return callKafka<ConnectOperationResult>("kafka/connect/connectors/create", { cluster, connector, config }); },
  connectDelete(cluster: string, connector: string, confirmConnector: string) { return callKafka<ConnectOperationResult>("kafka/connect/connectors/delete", { cluster, connector, confirmConnector }); },
  connectAction(cluster: string, connector: string, action: ConnectAction) { return callKafka<ConnectOperationResult>("kafka/connect/connectors/action", { cluster, connector, action }); },
  connectTaskRestart(cluster: string, connector: string, taskId: number) { return callKafka<ConnectOperationResult>("kafka/connect/tasks/restart", { cluster, connector, taskId }); },
  connectResetOffsets(cluster: string, connector: string, confirmConnector: string) { return callKafka<ConnectOperationResult>("kafka/connect/offsets/reset", { cluster, connector, confirmConnector }); },
  ksqlServers() { return callKafka<{ servers: KsqlServer[] }>("kafka/ksql/servers/list"); },
  ksqlInfo(server: string) { return callKafka<KsqlServerInfo>("kafka/ksql/info", { server }); },
  // Push queries run until maxRows / timeoutMs: give the host call 10s headroom past the backend deadline.
  ksqlExecute(server: string, ksql: string, options: KsqlExecuteOptions = {}) { return callKafka<KsqlExecuteResult>("kafka/ksql/execute", { server, ksql, ...options }, { timeoutMs: (options.timeoutMs ?? 15000) + 10000 }); },
  ksqlStreams(server: string) { return callKafka<{ streams: KsqlSource[] }>("kafka/ksql/streams/list", { server }); },
  ksqlTables(server: string) { return callKafka<{ tables: KsqlSource[] }>("kafka/ksql/tables/list", { server }); },
  metricsSettings() { return callKafka<MetricsSettings>("kafka/metrics/settings"); },
  clusterMetrics() { return callKafka<{ metrics: MetricSample[]; collectedAt: number }>("kafka/metrics/cluster"); },
  brokerMetrics(brokerId: number) { return callKafka<BrokerMetrics>("kafka/metrics/broker", { brokerId }); },
  exportMetrics() { return callKafka<{ text: string; count: number; warnings: string[] }>("kafka/metrics/export", {}, { timeoutMs: 60000 }); },
  pushMetrics() { return callKafka<{ success: boolean; pushed: number; warnings: string[] }>("kafka/metrics/push", {}, { timeoutMs: 60000 }); },
  graphsList() { return callKafka<{ graphs: GraphDescription[] }>("kafka/metrics/graphs/list"); },
  graphData(id: string, parameters: Record<string, string>, from?: string, to?: string) {
    return callKafka<PrometheusQueryResponse>("kafka/metrics/graphs/data", { id, parameters, ...(from ? { from } : {}), ...(to ? { to } : {}) });
  },

  // brokers
  brokersList() {
    return callKafka<BrokersListResult>("kafka/brokers/list");
  },
  brokersConfig(brokerId: number) {
    return callKafka<{ entries: ConfigEntry[] }>("kafka/brokers/config", { brokerId });
  },

  // topics
  topicsList(includeInternal = false) {
    return callKafka<{ topics: KafkaTopic[] }>("kafka/topics/list", includeInternal ? { includeInternal: true } : {});
  },
  topicsDescribe(topic: string) {
    return callKafka<{ partitions: TopicPartitionInfo[] }>("kafka/topics/describe", { topic });
  },
  topicsCreate(topics: string[], partitions: number, replicationFactor: number, config?: Record<string, string>) {
    return callKafka<{ results: Array<{ topic: string; ok: boolean; error?: string }> }>(
      "kafka/topics/create",
      { topics, partitions, replicationFactor, ...(config && Object.keys(config).length > 0 ? { config } : {}) },
    );
  },
  topicsDelete(topics: string[], confirmTopic: string) {
    return callKafka<{ results: Array<{ topic: string; ok: boolean; error?: string }> }>(
      "kafka/topics/delete",
      { topics, confirmTopic },
    );
  },
  topicsPartitionsUpdate(partitions: Record<string, number>) {
    return callKafka<{ results: Array<{ topic: string; ok: boolean; error?: string }> }>(
      "kafka/topics/partitions/update",
      { partitions },
    );
  },
  topicsConfigGet(topic: string) {
    return callKafka<{ entries: ConfigEntry[] }>("kafka/topics/config/get", { topic });
  },
  topicsConfigAlter(topic: string, config: Record<string, string>, deleteKeys: string[] = []) {
    return callKafka<{ results: ConfigAlterResult[] }>("kafka/topics/config/alter", { topic, config, deleteKeys });
  },
  topicsOffsetsList(topics: string[], offsetTime?: string) {
    return callKafka<{ rows: TopicOffsetRow[] }>(
      "kafka/topics/offsets/list",
      offsetTime !== undefined ? { topics, offsetTime } : { topics },
    );
  },

  // groups
  groupsList() {
    return callKafka<{ groups: KafkaGroup[] }>("kafka/groups/list");
  },
  groupsDescribe(group: string) {
    return callKafka<{ members: GroupMember[] }>("kafka/groups/describe", { group });
  },
  groupsOffsetsList(group: string, topics?: string[]) {
    return callKafka<GroupOffsetsList>(
      "kafka/groups/offsets/list",
      topics?.length ? { group, topics } : { group },
    );
  },
  // confirmGroup 与后端 confirmTopic 同级门禁（§6：与 group 同名才放行）。
  groupsDelete(group: string, confirmGroup: string) {
    return callKafka<{ success: boolean }>("kafka/groups/delete", { group, confirmGroup });
  },
  groupsOffsetsReset(
    group: string,
    topics: string[],
    resetTo: "earliest" | "latest" | "timestamp" | "partitionOffset",
    extra: { timestampMs?: number; partitionOffsets?: Record<string, Record<string, number>> } = {},
  ) {
    return callKafka<{ rows: Array<{ topic: string; partition: number; ok: boolean; error?: string }> }>(
      "kafka/groups/offsets/reset",
      { group, topics, resetTo, ...extra },
    );
  },

  // acls
  aclsList(filter: AclFilter) {
    return callKafka<{ acls: KafkaAcl[] }>("kafka/acls/list", { filter });
  },
  aclsCreate(acl: KafkaAcl) {
    return callKafka<{ success: boolean }>("kafka/acls/create", { acl });
  },
  aclsDelete(filter: AclFilter) {
    // matched 是逐条删除结果数组而非计数（与后端 ACLsDeleteResult 对齐，
    // 评审 M-4：此前声明为 number，真实后端下删除提示计数错误）。
    return callKafka<{ matched: AclDeleteMatch[] }>("kafka/acls/delete", { filter });
  },

  // messages
  messagesProduce(params: {
    topic: string;
    key?: string;
    value?: string;
    /** key 的 base64 保真载荷（keyBase64 与 key 二选一，Phase 2）。 */
    keyBase64?: string;
    /** value 的 base64 保真载荷（与 value 二选一，Phase 2）。 */
    valueBase64?: string;
    headers?: Record<string, string>;
    partition?: number;
    count?: number;
    compression?: Compression;
    schema?: SchemaAttach;
    /** 投递确认级别（缺省 all）。 */
    acks?: ProduceAcks;
    /** 幂等生产开关（缺省 true = franz-go 默认幂等开；false 关闭）。 */
    enableIdempotence?: boolean;
  }) {
    return callKafka<ProduceResult>("kafka/messages/produce", params);
  },
  // 一次性消费：callKafka 的前端默认超时豁免本方法（后端扫描窗 params.timeoutMs
  // + consumeId 取消已是完整的时长/取消边界，见 INVOKE_TIMEOUT_EXEMPT_METHODS）。
  messagesConsume(params: ConsumeParams, options?: { timeoutMs?: number }) {
    return callKafka<ConsumeResult>("kafka/messages/consume", params, options);
  },
  /** 提前中断在途一次性消费（停止按钮）；原请求会尽快返回 cancelled=true 的部分结果。未知/已结束 id 返回 success:false。 */
  /** kafbat executeSmartFilterTest: evaluate a CEL script on a sample record (no broker access). */
  messagesFilterTest(sample: FilterTestSample) {
    return callKafka<FilterTestResult>("kafka/messages/filter/test", sample);
  },
  messagesConsumeCancel(consumeId: string) {
    return callKafka<{ success: boolean }>("kafka/messages/consume/cancel", { consumeId });
  },
  // 工作台导出走前端序列化（所见即所导），本方法仅契约保留；retentionTruncated
  // 为后端留存预算兜底标记（评审 H-1）。
  messagesExport(params: ConsumeParams & { format: "json" | "csv"; limit: number }) {
    return callKafka<{ content: string; filename: string; contentType: string; scanned: number; matched: number; exported: number; hasMore: boolean; retentionTruncated?: boolean }>("kafka/messages/export", params);
  },

  // stream
  streamStart(params: ConsumeParams) {
    return callKafka<{ sessionId: string }>("kafka/stream/start", params);
  },
  streamStop(sessionId?: string, all = false) {
    return callKafka<{ success: boolean }>("kafka/stream/stop", sessionId && !all ? { sessionId } : { all: true });
  },
  streamPause(sessionId: string) {
    return callKafka<{ status: StreamStatus }>("kafka/stream/pause", { sessionId });
  },
  streamResume(sessionId: string) {
    return callKafka<{ status: StreamStatus }>("kafka/stream/resume", { sessionId });
  },
  streamStatus(sessionId: string) {
    return callKafka<{ status: StreamStatus }>("kafka/stream/status", { sessionId });
  },
  // 本连接（callKafka 自动带 connectionId）的全部流会话：标签页刷新/重开后
  // sessionId 随前端内存丢失，孤儿会话靠这里重新可见、可停。
  streamList() {
    return callKafka<{ sessions: StreamSessionSummary[] }>("kafka/stream/list");
  },
  streamMessages(sessionId: string, offset: number, limit: number) {
    return callKafka<{ messages: KafkaMessage[]; total?: number }>("kafka/stream/messages", { sessionId, offset, limit });
  },

  // presets + statuses（照 ldap/presets、ldap/connections/statuses 形态）
  presetsList() {
    return callKafka<{ presets: KafkaPreset[] }>("kafka/presets/list");
  },
  // save/remove 返回操作结果（照后端 main.go presetsSave/presetsRemove）；
  // 此前误标为 { presets }——契约漂移靠「调用点丢弃返回值后重拉列表」掩盖。
  presetsSave(preset: KafkaPreset) {
    return callKafka<{ success: boolean; preset: KafkaPreset }>("kafka/presets/save", { preset });
  },
  presetsRemove(id: string) {
    return callKafka<{ success: boolean }>("kafka/presets/remove", { id });
  },
  connectionStatuses() {
    return callKafka<{ statuses: KafkaConnectionStatus[] }>("kafka/connections/statuses");
  },

  // schema registry（Phase 2 冻结契约 + Phase P registry 参数；只读/写门禁与
  // delete 双门禁同 §6。registry 省略 = 连接默认提供方，与旧 sidecar 兼容）
  schemaTest(registry?: SchemaRegistryProvider) {
    return callKafka<SchemaTestResult>(
      "kafka/schema/test",
      registry ? { registry } : {},
    );
  },
  schemaSubjectsList(registry?: SchemaRegistryProvider) {
    return callKafka<{ subjects: SchemaSubject[] }>(
      "kafka/schema/subjects/list",
      registry ? { registry } : {},
    );
  },
  schemaVersionsList(subject: string, registry?: SchemaRegistryProvider) {
    return callKafka<{ versions: SchemaVersionRow[] }>(
      "kafka/schema/versions/list",
      registry ? { subject, registry } : { subject },
    );
  },
  schemaGet(subject: string, version?: number, registry?: SchemaRegistryProvider) {
    const base: Record<string, unknown> = version !== undefined ? { subject, version } : { subject };
    return callKafka<SchemaDetail>("kafka/schema/get", registry ? { ...base, registry } : base);
  },
  schemaVersionsCompare(subject: string, fromVersion: number, toVersion: number, registry?: SchemaRegistryProvider) {
    return callKafka<SchemaDiff>(
      "kafka/schema/versions/compare",
      registry ? { subject, fromVersion, toVersion, registry } : { subject, fromVersion, toVersion },
    );
  },
  schemaCompatibilityGet(subject?: string, registry?: SchemaRegistryProvider) {
    const base: Record<string, unknown> = subject ? { subject } : {};
    return callKafka<SchemaCompatibility>("kafka/schema/compatibility/get", registry ? { ...base, registry } : base);
  },
  schemaCompatibilitySet(subject: string | undefined, level: SchemaCompatibilityLevel, registry?: SchemaRegistryProvider) {
    const base: Record<string, unknown> = subject ? { subject, level } : { level };
    return callKafka<SchemaCompatibility>("kafka/schema/compatibility/set", registry ? { ...base, registry } : base);
  },
  schemaCompatibilityCheck(
    subject: string,
    format: "avro" | "json",
    schema: string,
    version?: number,
    registry?: SchemaRegistryProvider,
  ) {
    const base: Record<string, unknown> =
      version !== undefined ? { subject, format, schema, version } : { subject, format, schema };
    return callKafka<SchemaCompatibilityCheckResult>(
      "kafka/schema/compatibility/check",
      registry ? { ...base, registry } : base,
    );
  },
  schemaRegister(subject: string, format: SchemaFormat, schema: string, registry?: SchemaRegistryProvider, normalize?: boolean) {
    const base: Record<string, unknown> = { subject, format, schema };
    if (normalize) base.normalize = true;
    return callKafka<SchemaRegisterResult>(
      "kafka/schema/register",
      registry ? { ...base, registry } : base,
    );
  },
  schemaDelete(subject: string, registry?: SchemaRegistryProvider) {
    return callKafka<{ deletedVersions: number[] }>(
      "kafka/schema/delete",
      registry ? { subject, registry } : { subject },
    );
  },
  schemaDeleteVersion(subject: string, version: number, registry?: SchemaRegistryProvider) {
    return callKafka<{ deletedVersions: number[] }>(
      "kafka/schema/delete/version",
      registry ? { subject, version, registry } : { subject, version },
    );
  },
};

// -- Kafbat parity admin surface (backend/internal/kafkaconn/admin.go, acl_extra.go, analysis.go) --

export interface ClusterBrokerStats { nodeId: number; host: string; port: number; rack?: string; controller?: boolean; leaders: number; replicas: number; outOfSync: number; leaderSkew: number; replicaSkew: number }
export interface ClusterStats {
  clusterId?: string; controller: number; brokerCount: number; topicCount: number; internalTopicCount: number;
  partitionCount: number; onlinePartitionCount: number; offlinePartitionCount: number; underReplicatedPartitions: number;
  replicaCount: number; inSyncReplicaCount: number; outOfSyncReplicaCount: number; brokers: ClusterBrokerStats[];
}
export interface TopicSpecResult { topic: string; partitions: number; replicationFactor: number; config: Record<string, string> }
export interface ReplicaAssignment { partition: number; replicas: number[]; error?: string }
export interface ActiveProducer { partition: number; leader: number; producerId: number; producerEpoch: number; lastSequence: number; lastTimestamp: number; coordinatorEpoch: number; currentTxnStartOffset: number }
export interface GroupLagSummary { group: string; state?: string; coordinator: number; members: number; topics: string[]; lag: number; error?: string }
export interface AnalysisSizeStats { sum: number; min: number; max: number; avg: number; p50: number; p75: number; p95: number; p99: number; p999: number; samples: number }
export interface AnalysisStats {
  partition?: number; totalMessages: number; minOffset?: number; maxOffset?: number; minTimestamp?: number; maxTimestamp?: number;
  nullKeys: number; nullValues: number; approxUniqKeys: number; approxUniqValues: number; keySize: AnalysisSizeStats; valueSize: AnalysisSizeStats;
  hourlyCounts?: Array<{ hourStart: number; count: number }>;
}
export type AnalysisState = "none" | "running" | "completed" | "canceled" | "failed";
export interface AnalysisStatus { topic: string; state: AnalysisState; scanned: number; total: number; percent: number; startedAt?: number; finishedAt?: number; error?: string; result?: { total: AnalysisStats; partitions: AnalysisStats[] } }
export interface LogDirPartition { partition: number; size: number; offsetLag: number; isFuture?: boolean }
export interface LogDirInfo { broker: number; dir: string; error?: string; size: number; totalBytes: number; usableBytes: number; topics: Array<{ topic: string; size: number; partitions: LogDirPartition[] }> }
export type AclTemplateKind = "consumer" | "producer" | "streams";
export interface AclTemplateParams {
  kind: AclTemplateKind; principal: string; host?: string; topics?: string[]; topicsPrefix?: string; groups?: string[]; groupsPrefix?: string;
  transactionalId?: string; transactionalIdPrefix?: string; idempotent?: boolean; applicationId?: string; inputTopics?: string[]; outputTopics?: string[];
}
export interface AclSyncResult { toAdd: KafkaAcl[]; toDelete: KafkaAcl[]; applied: boolean; errors: string[] }
export interface QuotaEntity { user?: string; clientId?: string; ip?: string }
export interface ClientQuota extends QuotaEntity { quotas: Record<string, number> }

/** 删除后重建需要等待 broker 异步删除完成（后端最多 30s），前端放宽到 60s。 */
const RECREATE_TIMEOUT_MS = 60_000;

export const adminApi = {
  clusterStats() { return callKafka<ClusterStats>("kafka/cluster/stats"); },
  topicClone(topic: string, newTopic: string, partitions?: number, replicationFactor?: number) {
    return callKafka<TopicSpecResult>("kafka/topics/clone", { topic, newTopic, ...(partitions ? { partitions } : {}), ...(replicationFactor ? { replicationFactor } : {}) });
  },
  topicRecreate(topic: string, confirmTopic: string) {
    return callKafka<TopicSpecResult>("kafka/topics/recreate", { topic, confirmTopic }, { timeoutMs: RECREATE_TIMEOUT_MS });
  },
  topicReplicationUpdate(topic: string, replicationFactor: number) {
    return callKafka<{ topic: string; replicationFactor: number; assignments: ReplicaAssignment[] }>("kafka/topics/replication/update", { topic, replicationFactor });
  },
  topicProducers(topic: string) { return callKafka<{ producers: ActiveProducer[]; errors: Array<{ partition: number; error: string }> }>("kafka/topics/producers/list", { topic }); },
  topicGroups(topic: string) { return callKafka<{ groups: GroupLagSummary[] }>("kafka/topics/groups", { topic }); },
  analysisStart(topic: string) { return callKafka<AnalysisStatus>("kafka/topics/analysis/start", { topic }); },
  analysisStatus(topic: string) { return callKafka<AnalysisStatus>("kafka/topics/analysis/status", { topic }); },
  analysisCancel(topic: string) { return callKafka<AnalysisStatus>("kafka/topics/analysis/cancel", { topic }); },
  groupsLag() { return callKafka<{ groups: GroupLagSummary[] }>("kafka/groups/lag"); },
  groupOffsetsDelete(group: string, topic: string, confirmGroup: string) {
    return callKafka<{ rows: Array<{ partition: number; ok: boolean; error?: string }> }>("kafka/groups/offsets/delete", { group, topic, confirmGroup });
  },
  /** value=null 删除动态配置；brokerId 省略 = 集群级默认。 */
  brokerConfigAlter(brokerId: number | undefined, name: string, value: string | null) {
    return callKafka<{ success: boolean }>("kafka/brokers/config/alter", { ...(brokerId === undefined ? {} : { brokerId }), name, value });
  },
  logDirs(brokerIds?: number[]) { return callKafka<{ logDirs: LogDirInfo[] }>("kafka/brokers/logdirs", brokerIds?.length ? { brokerIds } : {}); },
  logDirMove(brokerId: number, topic: string, partition: number, logDir: string) {
    return callKafka<{ success: boolean }>("kafka/brokers/logdirs/move", { brokerId, topic, partition, logDir });
  },
  aclTemplate(params: AclTemplateParams, dryRun: boolean) {
    return callKafka<{ acls: KafkaAcl[]; applied: boolean; errors: string[] }>("kafka/acls/template/create", { ...params, dryRun });
  },
  aclCsvExport() { return callKafka<{ content: string; filename: string; count: number }>("kafka/acls/csv/export"); },
  aclCsvSync(content: string, dryRun: boolean) { return callKafka<AclSyncResult>("kafka/acls/csv/sync", { content, dryRun }); },
  quotasList() { return callKafka<{ quotas: ClientQuota[] }>("kafka/quotas/list"); },
  quotaUpsert(entity: QuotaEntity, quotas: Record<string, number>) { return callKafka<{ success: boolean }>("kafka/quotas/upsert", { ...entity, quotas }); },
};

// -- events (§5.4) ------------------------------------------------------------

export interface KafkaStreamMessagesEvent {
  sessionId: string;
  messages: KafkaMessage[];
  totalScanned?: number;
  totalMatched?: number;
  paused?: boolean;
  /** 当前 sidecar ring buffer 内的消息数（前端 dropped 估算用）。 */
  bufferSize: number;
}

export interface KafkaStreamErrorEvent {
  sessionId: string;
  error: string;
}

export interface KafkaAuditEvent {
  connectionId: string;
  action: string;
  target: string;
  result: "ok" | "denied" | "error";
}
