/**
 * 消费表单状态（自 MessagesPanel.vue 拆出）：§5.3 全参数表单 refs、摘要条
 * chips、筛选区分组开合记忆、时间双模式输入、fieldFilters 编辑、schema 挂载、
 * ConsumeParams 构建与消费预设（save/apply/remove）。组件保留消费执行、
 * MCP intent、导出等编排逻辑。
 *
 * 纯状态 + 纯函数拼装；副作用只有 pluginStore 开合记忆与 kafkaApi 预设调用。
 */
import { computed, ref, watch } from "vue";
import { t } from "../lib/i18n";
import { MSG_FILTERS_KEY, MSG_FORM_OPEN_KEY, pluginStore } from "../lib/pluginStore";
import { kafkaApi, type ConsumeParams, type DecodeMode, type Decompression, type SerdeName, type FieldFilter, type IsolationLevel, type MatchMode, type OffsetStrategy, type SchemaAttach, type SchemaFormat, type SchemaSubject } from "../lib/api";
import {
  fieldFilterIssue,
  isRangeReversed,
  nowDatetimeLocal,
  offsetTimeToParam,
  offsetTimeToUnixMs,
  parsePartitionList,
  parsePartitionOffsetsText,
  switchTimeInputMode,
  unixMsToDatetimeLocal,
  validateConsumeForm,
} from "../lib/consumeForm";

/** 非空正整数解析（limit/timeout/maxScan 等）；非法回退 fallback。 */
export function positiveInt(value: unknown, fallback: number): number {
  const parsed = Number.parseInt(String(value ?? "").trim(), 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

/** 可空数字解析（offsetFrom/To）：空串 → undefined，非数字 → undefined。 */
export function optionalNumber(value: unknown): number | undefined {
  // P1-6：Vue 3 对 <input type="number"> 的 v-model 可能给 number（科学计数/清空
  // 过程），直接 .trim() 抛 TypeError 且消费请求不发出——入参一律 String 归一
  // （与 ProducePanel/GroupsPanel 同范式修复）。
  const trimmed = String(value ?? "").trim();
  if (!trimmed) return undefined;
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export interface UseConsumeFormOptions {
  /** 当前选中 topic（App 单一来源；buildParams 缺省 topic 用）。 */
  topic: () => string;
  /** 连接 SR provider（Phase P）：glue 时 schema 挂载区禁用。 */
  srProvider: () => string | undefined;
  notify: (message: string) => void;
  error: (message: string) => void;
}

/**
 * 表单默认值：初始 refs 与 resetForm 共用的单一来源（避免两处漂移）。
 * 默认 recent（每分区从日志末端回退扫描窗口起读）：latest 只等新消息，查历史
 * 永远「已扫描 0」（issue #16）；流式面板不受影响（订阅语义本就是 tail）。
 */
const FORM_DEFAULTS = {
  groupId: "",
  offsetStrategy: "recent" as OffsetStrategy,
  offsetTimeText: "",
  partitionsText: "",
  partitionOffsetsText: "",
  limit: "100",
  // 15s：跨境/冷启动链路 5s 极易超时空手而归（后端缺省回退同值，协议文档同步）。
  timeoutMs: "15000",
  maxScanRecords: "10000",
  isolationLevel: "read_uncommitted" as IsolationLevel,
  commit: false,
  filterText: "",
  keyFilterText: "",
  valueFilterText: "",
  headerFilterText: "",
  celFilterText: "",
  matchMode: "contains" as MatchMode,
  timestampFrom: "",
  timestampTo: "",
  offsetFrom: "",
  offsetTo: "",
  decode: "none" as DecodeMode,
  decompression: "none" as Decompression,
  keySerde: "string" as SerdeName,
  valueSerde: "string" as SerdeName,
  // schemaEnabled 不设固定默认值：由连接是否配置 Confluent SR 决定（srAutoMount）。
  schemaSubject: "",
  schemaVersionText: "",
  schemaFormat: "protobuf" as SchemaFormat,
};

export function useConsumeForm(options: UseConsumeFormOptions) {
  // -- form state ---------------------------------------------------------------

  const groupId = ref(FORM_DEFAULTS.groupId);
  const offsetStrategy = ref<OffsetStrategy>(FORM_DEFAULTS.offsetStrategy);
  const offsetTimeText = ref(FORM_DEFAULTS.offsetTimeText);
  const partitionsText = ref(FORM_DEFAULTS.partitionsText);
  const partitionOffsetsText = ref(FORM_DEFAULTS.partitionOffsetsText);
  const limit = ref(FORM_DEFAULTS.limit);
  const timeoutMs = ref(FORM_DEFAULTS.timeoutMs);
  const maxScanRecords = ref(FORM_DEFAULTS.maxScanRecords);
  const isolationLevel = ref<IsolationLevel>(FORM_DEFAULTS.isolationLevel);
  const commit = ref(FORM_DEFAULTS.commit);
  const filterText = ref(FORM_DEFAULTS.filterText);
  const keyFilterText = ref(FORM_DEFAULTS.keyFilterText);
  const valueFilterText = ref(FORM_DEFAULTS.valueFilterText);
  const headerFilterText = ref(FORM_DEFAULTS.headerFilterText);
  /** kafbat-compatible CEL smart filter (backend celFilter). */
  const celFilterText = ref(FORM_DEFAULTS.celFilterText);
  const matchMode = ref<MatchMode>(FORM_DEFAULTS.matchMode);
  const fieldFilters = ref<FieldFilter[]>([]);
  const timestampFrom = ref(FORM_DEFAULTS.timestampFrom);
  const timestampTo = ref(FORM_DEFAULTS.timestampTo);
  const offsetFrom = ref(FORM_DEFAULTS.offsetFrom);
  const offsetTo = ref(FORM_DEFAULTS.offsetTo);
  const decode = ref<DecodeMode>(FORM_DEFAULTS.decode);
  const decompression = ref<Decompression>(FORM_DEFAULTS.decompression);
  const keySerde = ref<SerdeName>(FORM_DEFAULTS.keySerde);
  const valueSerde = ref<SerdeName>(FORM_DEFAULTS.valueSerde);

  const presets = ref<Array<{ id: string; name: string }>>([]);
  const presetName = ref("");

  // -- 摘要条（收起态）：开合记忆 dbx.kafka.ui.msgFormOpen；无记忆时
  // 「未选 topic 或尚无结果」默认展开、消费成功后自动收起为摘要条。-------------
  // （键常量与持久化通道统一在 lib/pluginStore：宿主 storage → localStorage 降级。）

  function loadStoredFormOpen(): boolean | null {
    try {
      const raw = pluginStore.getItem(MSG_FORM_OPEN_KEY);
      if (raw === "1") return true;
      if (raw === "0") return false;
    } catch {
      /* 存储不可用：走默认 */
    }
    return null;
  }

  const storedFormOpen = loadStoredFormOpen();
  // 条件抽屉（consume-drawer）默认收起：单行消费条 + 结果表格是常态布局。
  const formOpen = ref(storedFormOpen ?? false);

  watch(formOpen, (open) => {
    try {
      pluginStore.setItem(MSG_FORM_OPEN_KEY, open ? "1" : "0");
    } catch {
      /* 内存态即可 */
    }
  });

  function toggleFormOpen() {
    formOpen.value = !formOpen.value;
  }

  // 摘要 chips：策略文案映射（无新增 i18n key，复用既有 strategy*/formatRaw）。
  const STRATEGY_LABEL_KEYS: Record<OffsetStrategy, string> = {
    latest: "messages.strategyLatest",
    recent: "messages.strategyRecent",
    earliest: "messages.strategyEarliest",
    committed: "messages.strategyCommitted",
    timestamp: "messages.strategyTimestamp",
    offset: "messages.strategyOffset",
  };
  const strategyLabel = computed(() => t(STRATEGY_LABEL_KEYS[offsetStrategy.value]));
  const decodeLabel = computed(() => {
    const base = decompression.value !== "none" ? `${decode.value} · ${decompression.value}` : decode.value === "none" ? t("messages.formatRaw") : decode.value;
    return valueSerde.value !== "string" ? `${base} · ${valueSerde.value}` : base;
  });
  // 生效过滤条件数：三+1 通道文本非空 + 启用且有值的 fieldFilters 行 + 时间/
  // offset 范围有值（对齐后端 hasConsumeFilter：范围同样是过滤、与 commit 互斥，
  // 此前不计导致 commit+时间范围前端放行、后端 -32000 拒绝，badge 亦漏计）。
  const filterCount = computed(() => {
    let count = 0;
    if (filterText.value.trim()) count += 1;
    if (keyFilterText.value.trim()) count += 1;
    if (valueFilterText.value.trim()) count += 1;
    if (headerFilterText.value.trim()) count += 1;
    if (celFilterText.value.trim()) count += 1;
    count += fieldFilters.value.filter((row) => row.enabled && row.value.trim().length > 0).length;
    // 范围解析合法才计数；倒序范围由 uiTimeRangeInvalid 单独告警。
    if (offsetTimeToUnixMs(timestampFrom.value) !== null) count += 1;
    if (offsetTimeToUnixMs(timestampTo.value) !== null) count += 1;
    if (optionalNumber(offsetFrom.value) !== undefined) count += 1;
    if (optionalNumber(offsetTo.value) !== undefined) count += 1;
    return count;
  });
  // 文本/字段匹配通道（matchMode 只作用于这一层；时间/offset 范围与匹配方式无关，
  // 仅设范围时不上送 matchMode，payload 与旧语义一致）。
  const hasTextFilters = computed(() => {
    if (filterText.value.trim() || keyFilterText.value.trim() || valueFilterText.value.trim() || headerFilterText.value.trim()) return true;
    return fieldFilters.value.some((row) => row.enabled && row.value.trim().length > 0);
  });

  // -- 筛选区分组（基础/定位/时间与范围/过滤/解码）：前两组（基础、定位）默认展开；
  // 后三组可折叠，开态记忆在 dbx.kafka.ui.msgFilters（JSON 对象，高级项折叠）。

  type ConsumeGroupKey = "basic" | "locate" | "timeRange" | "filter" | "decode";
  const GROUP_DEFAULTS: Record<ConsumeGroupKey, boolean> = { basic: true, locate: true, timeRange: true, filter: true, decode: false };
  // 可折叠记忆的组 = 除「基础」「定位」外的三组（前两组常驻展开，不落盘）。
  const COLLAPSIBLE_GROUPS = ["timeRange", "filter", "decode"] as const;

  function loadOpenGroups(): Record<ConsumeGroupKey, boolean> {
    const open = { ...GROUP_DEFAULTS };
    try {
      const raw = JSON.parse(pluginStore.getItem(MSG_FILTERS_KEY) ?? "") as Partial<Record<ConsumeGroupKey, unknown>> | null;
      if (raw && typeof raw === "object") {
        for (const key of COLLAPSIBLE_GROUPS) {
          if (typeof raw[key] === "boolean") open[key] = raw[key] as boolean;
        }
      }
    } catch {
      /* 无记忆/损坏 → 默认 */
    }
    return open;
  }

  const openGroups = ref(loadOpenGroups());

  watch(
    openGroups,
    (value) => {
      try {
        pluginStore.setItem(
          MSG_FILTERS_KEY,
          JSON.stringify(Object.fromEntries(COLLAPSIBLE_GROUPS.map((key) => [key, value[key]]))),
        );
      } catch {
        /* 存储不可用：仅内存态 */
      }
    },
    { deep: true },
  );

  function toggleGroup(key: ConsumeGroupKey) {
    openGroups.value[key] = !openGroups.value[key];
  }

  // -- 时间位点输入（offsetTime：datetime-local ↔ unix ms 双模式，与「时间与范围」
  // 同款交互；此前是纯文本框无日期选择器录入）------------------------------------

  const offsetTimeMode = ref<"datetime" | "unix">("datetime");
  // 非空且不可解析才标红（unix ms 数字串 / datetime-local / RFC3339 均合法）。
  const offsetTimeInvalid = computed(
    () => Boolean(offsetTimeText.value.trim()) && offsetTimeToParam(offsetTimeText.value) === null,
  );

  function toggleOffsetTimeMode() {
    const next = offsetTimeMode.value === "datetime" ? "unix" : "datetime";
    offsetTimeText.value = switchTimeInputMode(offsetTimeText.value, next);
    offsetTimeMode.value = next;
  }

  function setOffsetTimeNow() {
    offsetTimeText.value = offsetTimeMode.value === "unix" ? String(Date.now()) : nowDatetimeLocal();
  }

  /** 外部填充（preset / intent）按值形态同步模式：unix 毫秒串落进
   *  datetime-local 会显示为空，数字形态切 unix 模式、其余走 datetime。 */
  function setOffsetTimeValue(text: string) {
    offsetTimeText.value = text;
    offsetTimeMode.value = /^\d{10,}$/.test(text.trim()) ? "unix" : "datetime";
  }

  // -- 时间与范围输入（timestampFrom/To：datetime-local ↔ unix ms 双模式）---------

  const tsMode = ref<"datetime" | "unix">("datetime");

  const tsFromMs = computed(() => offsetTimeToUnixMs(timestampFrom.value));
  const tsToMs = computed(() => offsetTimeToUnixMs(timestampTo.value));
  const tsRangeReversed = computed(() => isRangeReversed(tsFromMs.value, tsToMs.value));
  const tsFromInvalid = computed(() => Boolean(timestampFrom.value.trim()) && tsFromMs.value === null);
  const tsToInvalid = computed(() => Boolean(timestampTo.value.trim()) && tsToMs.value === null);

  function toggleTsMode() {
    const next = tsMode.value === "datetime" ? "unix" : "datetime";
    timestampFrom.value = switchTimeInputMode(timestampFrom.value, next);
    timestampTo.value = switchTimeInputMode(timestampTo.value, next);
    tsMode.value = next;
  }

  function setNow(target: "from" | "to") {
    if (tsMode.value === "unix") {
      if (target === "from") timestampFrom.value = String(Date.now());
      else timestampTo.value = String(Date.now());
      return;
    }
    if (target === "from") timestampFrom.value = nowDatetimeLocal();
    else timestampTo.value = nowDatetimeLocal();
  }

  // -- fieldFilters 行校验（数值比较 operator 需要 value 可转数字）------------------

  function fieldFilterIssueKey(index: number): string | null {
    const row = fieldFilters.value[index];
    if (!row) return null;
    // fieldFilterIssue 纯函数返回片段（fieldValueNumeric）；展示统一走 uiFilterValueRequired。
    return fieldFilterIssue(row) ? "messages.uiFilterValueRequired" : null;
  }

  function fieldFilterIssueText(index: number): string {
    const key = fieldFilterIssueKey(index);
    return key ? t(key) : "";
  }

  // -- schema mount（Phase 2：SR 解码挂载，version 空 = latest）---------------------

  // 连接配置了 Confluent SR 时默认勾选挂载：Subject「任意」+ 版本「最新」，
  // 后端按消息内 schemaID 自动反查 subject/version，无需每个 topic 选一次。
  // Glue 仅管理面（下方 watch 强制关闭）；未配 SR 的连接不默认开启，避免
  // 给普通连接引入多余的 subjects/list 请求与 decodeError。
  const srAutoMount = computed(() => options.srProvider() === "confluent");
  const schemaEnabled = ref(srAutoMount.value);
  // 连接状态由 App 异步填充，切换连接时按新连接重置默认值；同一连接内
  // 用户手动开关不会被覆盖。
  watch(srAutoMount, (enabled) => {
    schemaEnabled.value = enabled;
  });
  const schemaSubjects = ref<SchemaSubject[]>([]);
  const schemaSubject = ref(FORM_DEFAULTS.schemaSubject);
  const schemaVersionText = ref(FORM_DEFAULTS.schemaVersionText);
  const schemaFormat = ref<SchemaFormat>(FORM_DEFAULTS.schemaFormat);
  // Phase P：Glue 仅管理面（消息编解码仅 Confluent wire format，后端 -32000 拒绝），
  // 前端同步禁用挂载区并提示（保留 discoverability，不隐藏）。
  const glueSchemaDisabled = computed(() => options.srProvider() === "glue");
  watch(glueSchemaDisabled, (disabled) => {
    if (disabled) schemaEnabled.value = false;
  });
  const schemaVersions = computed(() => {
    const subject = schemaSubjects.value.find((row) => row.subject === schemaSubject.value);
    const latest = subject?.latestVersion ?? 0;
    return Array.from({ length: Math.max(latest, 0) }, (_unused, index) => latest - index);
  });

  async function loadSchemaSubjects() {
    try {
      // registry 参数省略 = 连接默认提供方（Glue 下挂载区已禁用，此列表仅供展示兜底）。
      const response = await kafkaApi.schemaSubjectsList();
      schemaSubjects.value = response.subjects ?? [];
    } catch {
      // SR 未启用/旧 sidecar：挂载区下拉为空且可关闭，不阻断消费主流程。
      schemaSubjects.value = [];
    }
  }

  // immediate：默认勾选（初值即 true）时 watch 不会因赋值触发，须在创建时拉取。
  watch(
    schemaEnabled,
    (enabled) => {
      if (enabled && schemaSubjects.value.length === 0) void loadSchemaSubjects();
    },
    { immediate: true },
  );

  watch(schemaSubject, () => {
    schemaVersionText.value = "";
    const found = schemaSubjects.value.find((row) => row.subject === schemaSubject.value);
    if (found?.formats?.length) {
      schemaFormat.value = (found.formats.includes("protobuf")
        ? "protobuf"
        : (found.formats[0] as SchemaFormat)) ?? "protobuf";
    }
  });

  function buildSchemaAttach(): SchemaAttach | undefined {
    if (glueSchemaDisabled.value) return undefined;
    if (!schemaEnabled.value) return undefined;
    const version = Number.parseInt(schemaVersionText.value, 10);
    // 自动模式：Subject「任意」→ 下发空 subject/format，后端按 wire format
    // 里的 schemaID 反查，格式由 SR 注册元数据 schemaType 决定（不误锁 protobuf）。
    if (!schemaSubject.value) return { subject: "", format: "" };
    return {
      subject: schemaSubject.value,
      ...(Number.isFinite(version) && version > 0 ? { version } : {}),
      format: schemaFormat.value,
    };
  }

  // commit 开启后过滤通道全部禁用（§5.3：commit 与过滤互斥，后端同规则）。
  const filtersDisabled = computed(() => commit.value);
  // 显式 partitions 与 groupId 互斥（§5.3）。
  const groupDisabled = computed(() => parsePartitionList(partitionsText.value).length > 0);
  const partitionsDisabled = computed(() => commit.value || Boolean(groupId.value.trim()));
  const hasFilters = computed(() => filterCount.value > 0);

  // -- field filters editor -------------------------------------------------------

  function addFieldFilter() {
    fieldFilters.value.push({ source: "value", path: "", operator: "contains", value: "", enabled: true });
  }

  function removeFieldFilter(index: number) {
    fieldFilters.value.splice(index, 1);
  }

  /** 条件重置：全部表单字段回 FORM_DEFAULTS（含 fieldFilters 行与时间双模式）。
   *  布局态（formOpen/openGroups）与预设不动；presetName 输入草稿保留。 */
  function resetForm() {
    groupId.value = FORM_DEFAULTS.groupId;
    offsetStrategy.value = FORM_DEFAULTS.offsetStrategy;
    offsetTimeText.value = FORM_DEFAULTS.offsetTimeText;
    partitionsText.value = FORM_DEFAULTS.partitionsText;
    partitionOffsetsText.value = FORM_DEFAULTS.partitionOffsetsText;
    limit.value = FORM_DEFAULTS.limit;
    timeoutMs.value = FORM_DEFAULTS.timeoutMs;
    maxScanRecords.value = FORM_DEFAULTS.maxScanRecords;
    isolationLevel.value = FORM_DEFAULTS.isolationLevel;
    commit.value = FORM_DEFAULTS.commit;
    filterText.value = FORM_DEFAULTS.filterText;
    keyFilterText.value = FORM_DEFAULTS.keyFilterText;
    valueFilterText.value = FORM_DEFAULTS.valueFilterText;
    headerFilterText.value = FORM_DEFAULTS.headerFilterText;
    celFilterText.value = FORM_DEFAULTS.celFilterText;
    matchMode.value = FORM_DEFAULTS.matchMode;
    fieldFilters.value = [];
    timestampFrom.value = FORM_DEFAULTS.timestampFrom;
    timestampTo.value = FORM_DEFAULTS.timestampTo;
    offsetFrom.value = FORM_DEFAULTS.offsetFrom;
    offsetTo.value = FORM_DEFAULTS.offsetTo;
    decode.value = FORM_DEFAULTS.decode;
    decompression.value = FORM_DEFAULTS.decompression;
    keySerde.value = FORM_DEFAULTS.keySerde;
    valueSerde.value = FORM_DEFAULTS.valueSerde;
    schemaEnabled.value = srAutoMount.value; // 挂载开关按连接的 SR 配置，而非固定默认
    schemaSubject.value = FORM_DEFAULTS.schemaSubject;
    schemaVersionText.value = FORM_DEFAULTS.schemaVersionText;
    schemaFormat.value = FORM_DEFAULTS.schemaFormat;
    offsetTimeMode.value = "datetime";
    tsMode.value = "datetime";
  }

  // -- params build / validation ---------------------------------------------------

  function buildParams(topicOverride?: string): ConsumeParams {
    const offsetTime = offsetStrategy.value === "timestamp" ? offsetTimeToParam(offsetTimeText.value) : null;
    const partitions = parsePartitionList(partitionsText.value);
    const partitionOffsets = parsePartitionOffsetsText(partitionOffsetsText.value);
    const params: ConsumeParams = {
      topic: topicOverride ?? options.topic(),
      offsetStrategy: offsetStrategy.value,
      isolationLevel: isolationLevel.value,
      limit: positiveInt(limit.value, 100),
      timeoutMs: positiveInt(timeoutMs.value, 15000),
      maxScanRecords: positiveInt(maxScanRecords.value, 10000),
      decode: decode.value,
      decompression: decompression.value,
    };
    const schema = buildSchemaAttach();
    if (schema) params.schema = schema;
    if (keySerde.value !== "string") params.keySerde = keySerde.value;
    // valueSerde and Schema Registry decoding are exclusive (backend rejects both).
    if (valueSerde.value !== "string" && !schema) params.valueSerde = valueSerde.value;
    if (groupId.value.trim() && partitions.length === 0) params.groupId = groupId.value.trim();
    if (partitions.length > 0 && !params.groupId) params.partitions = partitions;
    if (offsetStrategy.value === "offset" && Object.keys(partitionOffsets).length > 0) {
      params.partitionOffsets = partitionOffsets;
    }
    if (offsetTime !== null) params.offsetTime = offsetTime;
    if (commit.value && params.groupId) {
      params.commit = true;
      return params; // commit 与过滤互斥，不再附带任何过滤字段
    }
    if (filterText.value.trim()) params.filter = filterText.value.trim();
    if (keyFilterText.value.trim()) params.keyFilter = keyFilterText.value.trim();
    if (valueFilterText.value.trim()) params.valueFilter = valueFilterText.value.trim();
    if (headerFilterText.value.trim()) params.headerFilter = headerFilterText.value.trim();
    if (hasTextFilters.value) params.matchMode = matchMode.value;
    if (celFilterText.value.trim()) params.celFilter = celFilterText.value.trim();
    const enabledFilters = fieldFilters.value.filter((row) => row.enabled && row.value.trim().length > 0);
    if (enabledFilters.length > 0) {
      params.fieldFilters = enabledFilters.map((row) => ({
        source: row.source,
        operator: row.operator,
        value: row.value,
        ...(row.path && row.path.trim() ? { path: row.path.trim() } : {}),
      }));
    }
    const tsFrom = offsetTimeToUnixMs(timestampFrom.value); // datetime-local/unix ms/RFC3339 → unix ms；空/非法 → null
    const tsTo = offsetTimeToUnixMs(timestampTo.value);
    const offFrom = optionalNumber(offsetFrom.value);
    const offTo = optionalNumber(offsetTo.value);
    if (tsFrom !== null) params.timestampFrom = tsFrom;
    if (tsTo !== null) params.timestampTo = tsTo;
    if (offFrom !== undefined) params.offsetFrom = offFrom;
    if (offTo !== undefined) params.offsetTo = offTo;
    return params;
  }

  // -- presets ---------------------------------------------------------------------

  async function loadPresets() {
    try {
      const response = await kafkaApi.presetsList();
      // type=monitor 的预设归 MonitorPanel 管（同一 store，互不混显）。
      presets.value = (response.presets ?? [])
        .filter((preset) => preset.params?.type !== "monitor")
        .map((preset) => ({ id: preset.id, name: preset.name }));
    } catch {
      presets.value = [];
    }
  }

  function currentFormParams(): ConsumeParams {
    return { ...buildParams(), topic: "" };
  }

  async function savePreset() {
    const name = presetName.value.trim();
    if (!name) return;
    try {
      await kafkaApi.presetsSave({ id: `preset-${Date.now()}`, name, params: currentFormParams() });
      presetName.value = "";
      options.notify(t("messages.presetSaved"));
      await loadPresets();
    } catch (cause) {
      options.error(cause instanceof Error ? cause.message : String(cause));
    }
  }

  // L-2 回归：快速连选两个预设时 presetsList 慢响应乱序，先选的会整体
  // 回填覆盖后选的——序号守卫只让最后一次选择落地。
  let applyPresetSeq = 0;

  async function applyPreset(id: string) {
    const seq = ++applyPresetSeq;
    try {
      const response = await kafkaApi.presetsList();
      const preset = (response.presets ?? []).find((row) => row.id === id);
      if (!preset || seq !== applyPresetSeq) return;
      const params = preset.params ?? {};
      groupId.value = params.groupId ?? "";
      offsetStrategy.value = params.offsetStrategy ?? "recent";
      setOffsetTimeValue(typeof params.offsetTime === "string" ? params.offsetTime : params.offsetTime ? String(params.offsetTime) : "");
      partitionsText.value = (params.partitions ?? []).join(",");
      partitionOffsetsText.value = Object.entries(params.partitionOffsets ?? {})
        .map(([partition, offset]) => `${partition}=${offset}`)
        .join(",");
      limit.value = String(params.limit ?? 100);
      timeoutMs.value = String(params.timeoutMs ?? 15000);
      maxScanRecords.value = String(params.maxScanRecords ?? 10000);
      isolationLevel.value = params.isolationLevel ?? "read_uncommitted";
      commit.value = params.commit === true;
      filterText.value = params.filter ?? "";
      keyFilterText.value = params.keyFilter ?? "";
      valueFilterText.value = params.valueFilter ?? "";
      headerFilterText.value = params.headerFilter ?? "";
      celFilterText.value = params.celFilter ?? "";
      matchMode.value = params.matchMode ?? "contains";
      fieldFilters.value = (params.fieldFilters ?? []).map((row) => ({ ...row, enabled: true }));
      decode.value = params.decode ?? "none";
      decompression.value = params.decompression ?? "none";
      keySerde.value = params.keySerde ?? "string";
      valueSerde.value = params.valueSerde ?? "string";
      // 时间/offset 范围过滤与 buildParams 保存侧对称（评审 M1：漏回填会让
      // 重放查询静默丢掉范围条件）。timestamp 存档为 unix ms → 还原
      // datetime-local 显示；offset 存档为 number → 文本框回填。
      timestampFrom.value = typeof params.timestampFrom === "number" ? unixMsToDatetimeLocal(params.timestampFrom) : "";
      timestampTo.value = typeof params.timestampTo === "number" ? unixMsToDatetimeLocal(params.timestampTo) : "";
      offsetFrom.value = params.offsetFrom !== undefined && params.offsetFrom !== null ? String(params.offsetFrom) : "";
      offsetTo.value = params.offsetTo !== undefined && params.offsetTo !== null ? String(params.offsetTo) : "";
      schemaEnabled.value = Boolean(params.schema);
      schemaSubject.value = params.schema?.subject ?? "";
      schemaVersionText.value = params.schema?.version !== undefined ? String(params.schema.version) : "";
      schemaFormat.value = params.schema?.format === "protobuf" || params.schema?.format === "json" ? params.schema.format : "avro";
      if (seq !== applyPresetSeq) return;
      options.notify(t("messages.presetApplied"));
    } catch (cause) {
      options.error(cause instanceof Error ? cause.message : String(cause));
    }
  }

  async function removePreset(id: string) {
    try {
      await kafkaApi.presetsRemove(id);
      await loadPresets();
      options.notify(t("messages.presetRemoved"));
    } catch (cause) {
      options.error(cause instanceof Error ? cause.message : String(cause));
    }
  }

  return {
    // form state
    groupId,
    offsetStrategy,
    offsetTimeText,
    partitionsText,
    partitionOffsetsText,
    limit,
    timeoutMs,
    maxScanRecords,
    isolationLevel,
    commit,
    filterText,
    keyFilterText,
    valueFilterText,
    headerFilterText,
    celFilterText,
    matchMode,
    fieldFilters,
    timestampFrom,
    timestampTo,
    offsetFrom,
    offsetTo,
    decode,
    decompression,
    keySerde,
    valueSerde,
    // 摘要条
    formOpen,
    toggleFormOpen,
    strategyLabel,
    decodeLabel,
    filterCount,
    // 分组开合
    openGroups,
    toggleGroup,
    // 时间双模式
    tsMode,
    tsFromMs,
    tsToMs,
    tsRangeReversed,
    tsFromInvalid,
    tsToInvalid,
    toggleTsMode,
    setNow,
    // 时间位点双模式
    offsetTimeMode,
    offsetTimeInvalid,
    toggleOffsetTimeMode,
    setOffsetTimeNow,
    setOffsetTimeValue,
    // fieldFilters
    fieldFilterIssueKey,
    fieldFilterIssueText,
    addFieldFilter,
    removeFieldFilter,
    resetForm,
    // schema 挂载
    schemaEnabled,
    schemaSubjects,
    schemaSubject,
    schemaVersionText,
    schemaFormat,
    glueSchemaDisabled,
    schemaVersions,
    // 互斥/联动
    filtersDisabled,
    groupDisabled,
    partitionsDisabled,
    hasFilters,
    // params / presets
    buildParams,
    loadPresets,
    savePreset,
    applyPreset,
    removePreset,
    presets,
    presetName,
  };
}
