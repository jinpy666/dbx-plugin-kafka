<script setup lang="ts">
// Kafka 工作台外壳：布局 + 连接上下文（照 ldap App.vue 的宿主桥用法）。
// 连接生命周期由宿主驱动（connection/test|connect|disconnect），工作台只持有
// connectionId；所有 kafka/* 调用经 lib/api.ts 注入 connectionId。
// 面板：messages / stream / produce / topics / groups / brokers / acls。
import { computed, defineAsyncComponent, nextTick, ref, onBeforeUnmount, onMounted, watch } from "vue";
import { Network, RefreshCw } from "@lucide/vue";
import { DBX_POPOVER, resolveAppearance, type DbxPluginAppearanceInput } from "./lib/appearance";
import { isDbxPluginTheme, onHostThemeChange, themeToAppearance } from "./lib/hostTheme";
import { setWorkbenchLocale, t } from "./lib/i18n";
import { kafkaApi, setKafkaConnectionId, type KafkaStreamErrorEvent, type KafkaStreamMessagesEvent, type KafkaTopic } from "./lib/api";
import { friendlyKafkaError } from "./lib/kafkaErrors";
import { decideConnectRetry, BOOT_RESTORE_REOPEN_FROM_ATTEMPT } from "./lib/connectRetry";
import { useTransportWatch } from "./lib/useTransportWatch";
import { parseAuditEvent, pushAuditItem, type AuditFeedItem } from "./lib/auditFeed";
import { useUiIntent, type UiIntentOutcome, type UseUiIntentResult } from "../../shared/frontend/uiIntent";
import { applyAppearanceColorVars, subscribeHostEnvironment } from "../../shared/frontend/hostThemeRuntime";
import TopicTree from "./components/TopicTree.vue";
import MessagesPanel from "./components/MessagesPanel.vue";
import StreamPanel from "./components/StreamPanel.vue";
import ConnectionsPanel from "./components/ConnectionsPanel.vue";
import AuditFeedPanel from "./components/AuditFeedPanel.vue";

// 启动性能（大数据量专项）：非默认 tab 的重面板（ag-grid / CodeMirror / 图表
// 所在）走 defineAsyncComponent + 首次访问才挂载（visited set + v-if）——模块
// 求值与实例化都推迟到首次进入；已访问面板用 v-show 常驻保状态。MessagesPanel
// （默认 tab）与 StreamPanel（App 转发流事件的 ref 目标，模块体轻）保持静态。
const ProducePanel = defineAsyncComponent(() => import("./components/ProducePanel.vue"));
const TopicsPanel = defineAsyncComponent(() => import("./components/TopicsPanel.vue"));
const GroupsPanel = defineAsyncComponent(() => import("./components/GroupsPanel.vue"));
const ConnectPanel = defineAsyncComponent(() => import("./components/ConnectPanel.vue"));
const KsqlPanel = defineAsyncComponent(() => import("./components/KsqlPanel.vue"));
const MetricsPanel = defineAsyncComponent(() => import("./components/MetricsPanel.vue"));
const BrokersPanel = defineAsyncComponent(() => import("./components/BrokersPanel.vue"));
const AclsPanel = defineAsyncComponent(() => import("./components/AclsPanel.vue"));
const SchemasPanel = defineAsyncComponent(() => import("./components/SchemasPanel.vue"));
const MonitorPanel = defineAsyncComponent(() => import("./components/MonitorPanel.vue"));
const AdminPanel = defineAsyncComponent(() => import("./components/admin/AdminPanel.vue"));

interface ConnectionSummary {
  name?: string;
  host?: string;
  port?: number;
  username?: string;
  color?: string;
  readOnly?: boolean;
  external_config?: Record<string, unknown>;
}

type PanelKey = "connect" | "ksql" | "metrics" | "messages" | "stream" | "produce" | "topics" | "groups" | "brokers" | "acls" | "schemas" | "monitor" | "admin";

const hostContext = ref<Record<string, unknown>>({});
const appearance = ref(resolveAppearance());
const ready = ref(false);
const initError = ref("");
const kafkaError = ref("");
const kafkaErrorDetail = ref("");
const notice = ref("");
const activePanel = ref<PanelKey>("messages");

// 懒挂载：首次访问才实例化面板（v-if），已访问面板 v-show 常驻保状态
// （Monitor 切走不停止采样是既有遗留语义，保持不变）。
const visitedPanels = ref<Set<PanelKey>>(new Set<PanelKey>(["messages"]));

function hasVisited(key: PanelKey): boolean {
  return visitedPanels.value.has(key);
}

function openPanel(key: PanelKey) {
  visitedPanels.value.add(key);
  activePanel.value = key;
  // MCP UI 快照（M3）：面板切换后主动上报（无 intentId，sidecar 覆盖最新快照）。
  uiIntentChannel.reportSnapshot({ panel: key, topic: selectedTopic.value || undefined });
}

const topics = ref<KafkaTopic[]>([]);
const topicsLoading = ref(false);
const topicsError = ref("");
const selectedTopic = ref("");
const connectTopicFilter = ref("");
const requestedGroup = ref("");
const adminTopic = ref("");
async function openAdminForTopic(topic: string) {
  // 同一 topic 再次跳转也要重新触发 Admin 面板的预选（先清空再赋值）。
  adminTopic.value = "";
  await nextTick();
  adminTopic.value = topic;
  openPanel("admin");
}
function openConnectForTopic(topic: string) { connectTopicFilter.value = topic; openPanel("connect"); }
function openConnectTopic(topic: string) { selectedTopic.value = topic; openPanel("messages"); }
async function openConnectGroup(group: string) {
  // Reopening the same group must also restore it after a manual selection change.
  requestedGroup.value = "";
  await nextTick();
  requestedGroup.value = group;
  openPanel("groups");
}

// F6-4：所选 topic 的分区数（topics/list 行已有该字段），供生产面板头部展示
// 与 partition 上界行内校验；未选中或列表未到时缺省 undefined（不做上界校验）。
const selectedTopicPartitionCount = computed(() =>
  topics.value.find((topic) => topic.name === selectedTopic.value)?.partitionCount,
);

const streamRef = ref<InstanceType<typeof StreamPanel>>();
const connectionsOpen = ref(false);

// MessagesPanel ref（MCP intent 落表面：applyIntentConsume/applyIntentSelect
// 经 defineExpose 暴露；面板常驻挂载（v-show），ref 恒可用）。
const messagesRef = ref<InstanceType<typeof MessagesPanel>>();

// -- MCP UI intent 通道（M3，shared/frontend/uiIntent 公共层） ----------------

const INTENT_PANELS: Record<string, PanelKey> = { messages: "messages", topics: "topics", groups: "groups", schemas: "schemas" };

const uiIntentHandlers = {
  focus: async (params: Record<string, unknown>): Promise<UiIntentOutcome> => {
    const panel = INTENT_PANELS[String(params.panel ?? "")];
    if (!panel) {
      return { status: "rejected", reason: t("intent.unknownPanel") };
    }
    openPanel(panel);
    return { status: "applied", summary: { panel } };
  },
  search: async (params: Record<string, unknown>): Promise<UiIntentOutcome> => {
    // 立即切到消息面板：MCP 检索必须可见地落到 UI（用户停在别的 tab 时，
    // 不切面板的填表+消费发生在 v-show 隐藏面板里，看起来像「没反应」）。
    openPanel("messages");
    const topic = String(params.topic ?? "").trim();
    if (topic && topic !== selectedTopic.value) selectTopic(topic);
    await nextTick(); // 等 props.topic 传播（watch 会清空旧结果，避免串台）
    if (!messagesRef.value) {
      return { status: "rejected", reason: t("intent.noMessagesPanel") };
    }
    const outcome = await messagesRef.value.applyIntentConsume(params);
    if (outcome.status === "applied") showNotice(t("intent.applied"));
    else if (outcome.reason) showNotice(t("intent.rejected", { reason: outcome.reason }));
    return outcome;
  },
  select: async (params: Record<string, unknown>): Promise<UiIntentOutcome> => {
    if (!messagesRef.value) {
      return { status: "rejected", reason: t("intent.noMessagesPanel") };
    }
    return messagesRef.value.applyIntentSelect(params);
  },
};

// intent 处理器引用 openPanel/selectTopic（上方函数声明提升），声明后装配；
// 快照型 report 的上报点：面板切换（openPanel）、topic 选中（selectTopic）。
// intent 通道句柄：宿主桥可能晚于模块求值注入（waitForHostApi 的存在即承认
// 该场景），而 useUiIntent 在 setup 期一次性捕获 window.dbxPlugin——桥未就绪
// 时事件订阅永久缺失且 report 静默丢弃，MCP kafka_ui_* 全部 pending 超时且
// 无声（评审 M-1，mock 在模块求值前同步注入桥所以 CI 不设防）。initialize()
// 在桥就绪后重建订阅；重试与卸载经 stop 成对摘除，不叠层。
let uiIntentChannel: UseUiIntentResult = useUiIntent("kafka", uiIntentHandlers);

// -- 连接弹窗交互 ----------------------------------------------------------------
// H-1 回归（2026-10-02）：壳层不再监听 keydown——ConnectionsPanel 内部已有
// 同一套 modalBehavior 实现（Esc 关闭 + Tab 焦点陷阱 + 助手子弹层让位）。
// 此前两层同时挂 window 监听，每按一次 Tab 走两次 decideModalKeydown，
// 焦点一次跳两个控件；壳层也不在 layerStack 内，与消费抽屉同开时 Esc 互抢。

const auditItems = ref<AuditFeedItem[]>([]);
let auditSeq = 0;

let noticeTimer = 0;
// X-P2/P3/P4 收敛：宿主环境订阅聚合句柄（shared/frontend/hostThemeRuntime）。
const unsubscribeEnvironment: Array<() => void> = [];
const unsubscribeEvent: Array<() => void> = [];

const connectionId = computed(() => String(hostContext.value.connectionId || ""));
const connection = computed<ConnectionSummary>(() => {
  const value = hostContext.value.connection;
  return value && typeof value === "object" ? (value as ConnectionSummary) : {};
});
// 写权限 = 宿主 context 未标记只读 且 后端策略层未开启只读门禁；
// 删除门禁 = 策略层 allow_delete（read_only 下后端强制无效，两门同时生效）。
const backendReadOnly = ref(false);
const backendAllowDelete = ref(false);
const canWrite = computed(() => !connection.value.readOnly && !backendReadOnly.value);
const canDelete = computed(() => canWrite.value && backendAllowDelete.value);
// SR provider（Phase P）：statuses.schemaRegistry.provider（旧 sidecar 缺省 = ""，
// 各面板按 confluent 处理；Glue 下消息面板的 schema 挂载区禁用 + 提示）。
const srProvider = ref<"confluent" | "glue" | "">("");

// 请求序号守卫：连接切换时旧连接的慢 statuses 响应此前会把新连接的策略
// 重置为放行默认并清空 srProvider（Glue 连接的 schema 挂载区因此错误启用）。
// 响应落地前校验序号与当前连接；statuses 里未命中本连接的响应整体丢弃、
// 保持现状（后端策略层仍兜底拦截），不做 permissive 重置。
let policySeq = 0;

async function refreshBackendPolicy() {
  const seq = ++policySeq;
  const wanted = connectionId.value;
  try {
    const result = await kafkaApi.connectionStatuses();
    if (seq !== policySeq || wanted !== connectionId.value) return;
    const mine = (result.statuses || []).find((row) => row.connectionId === wanted);
    if (!mine) return;
    backendReadOnly.value = mine.readOnly === true;
    // 旧 sidecar 缺 allowDelete 字段时不主动禁用删除按钮（后端仍会拒绝）。
    backendAllowDelete.value = mine.allowDelete !== false;
    const provider = mine.schemaRegistry?.provider;
    srProvider.value = provider === "confluent" || provider === "glue" ? provider : "";
  } catch {
    if (seq !== policySeq || wanted !== connectionId.value) return;
    backendReadOnly.value = false;
    backendAllowDelete.value = true;
    srProvider.value = "";
  }
}

const connectionIdentity = computed(() => {
  const host = connection.value.host || connection.value.name || connectionId.value;
  const identity = connection.value.username ? `${connection.value.username}@${host}` : host;
  const port = connection.value.port ? `:${connection.value.port}` : "";
  return `${identity}${port}`;
});
const toolbarStyle = computed(() => {
  const color = connection.value.color;
  if (!color) return undefined;
  // 连接色只做轻染色（P2-11）：浅色主题下 10% 红系会把整条工具栏染成错误态
  // 观感，降到 5%；颜色主线索由 identity 前的 4px 色条承担。
  const light = appearance.value.colorScheme === "light";
  return { backgroundColor: colorWithAlpha(color, light ? 0.05 : 0.1), boxShadow: `inset 0 1px 0 ${colorWithAlpha(color, light ? 0.12 : 0.18)}` };
});

// 颜色变量 → 宿主令牌名。宿主在插件根节点维护了令牌的字段交给 themeSync 桥
// 颜色变量 → 宿主令牌名探测/回退循环收敛到 shared 单点（X-P4，本策略以
// kafka 最初实现为准）；inline 写入会以更高优先级永久冻结 themeSync 桥的
// var() 引用（issue #25：暗色宿主下左栏/表格文字停留在错误快照）。
function applyAppearance(next?: DbxPluginAppearanceInput | null) {
  // 宿主可能缺字段（1.0 部分下发、1.1 theme 通道只带颜色令牌），按 DBX 规范色板补齐。
  const resolved = resolveAppearance(next);
  appearance.value = resolved;
  const root = document.documentElement;
  root.dataset.theme = resolved.colorScheme;
  root.style.colorScheme = resolved.colorScheme;
  applyAppearanceColorVars(root, resolved.colors);
  root.style.setProperty("--popover", DBX_POPOVER[resolved.colorScheme]);
  // 字体不在此内联回写：main.ts 安装的宿主令牌桥已把 --ui-font-family /
  // --mono-font-family 声明为宿主 --font-sans / --font-mono 的 var() 引用，
  // 内联样式会压过桥接样式，导致字体永远停留在插件默认栈。令牌缺失时
  // （Host API 1.0 / mock）桥自身的回退值与原默认一致，行为不变。
}

function showNotice(message: string) {
  notice.value = message;
  window.clearTimeout(noticeTimer);
  noticeTimer = window.setTimeout(() => (notice.value = ""), 3500);
}

function showError(messageOrCause: unknown) {
  const message = messageOrCause instanceof Error ? messageOrCause.message : String(messageOrCause ?? "");
  // 横幅展示本地化的可行动文案；原始错误串挂在 title 悬停里供排查。
  kafkaError.value = friendlyKafkaError(message);
  kafkaErrorDetail.value = kafkaError.value === message ? "" : message;
}

function dismissError() {
  kafkaError.value = "";
}

function colorWithAlpha(color: string, alpha: number) {
  const match = color.trim().match(/^#([0-9a-f]{3}|[0-9a-f]{6})$/i);
  if (!match) return `color-mix(in srgb, ${color} ${Math.round(alpha * 100)}%, transparent)`;
  const hex = match[1].length === 3 ? [...match[1]].map((part) => `${part}${part}`).join("") : match[1];
  const red = Number.parseInt(hex.slice(0, 2), 16);
  const green = Number.parseInt(hex.slice(2, 4), 16);
  const blue = Number.parseInt(hex.slice(4, 6), 16);
  return `rgb(${red} ${green} ${blue} / ${alpha})`;
}

// -- topics ---------------------------------------------------------------------

// -- topics ---------------------------------------------------------------------

// boot 恢复自愈（web/docker 刷新恢复场景）：工作台生命周期内的首次 topics
// 加载（initialize 调起）属于 boot 恢复路径——整页刷新/宿主重启后重建的
// iframe 可能跑赢宿主的 connect 重放，sidecar 以「connection … is not
// connected」拒绝。decideConnectRetry 对该类错误给有界固定节奏窗口，重放
// 晚到时自愈；真实失败（认证/网络/超时）保持直接报错。seq 取代 loading 标志
// 作并发守卫：boot 窗口轮询期间用户点刷新/重连要能打断旧循环（旧 loading
// 守卫会把这些入口静默吞掉），新调用递增 seq、旧循环醒来即弃。

let bootTopicsLoaded = false;
let loadTopicsSeq = 0;

async function loadTopics() {
  const seq = ++loadTopicsSeq;
  const bootRestore = !bootTopicsLoaded;
  // 本窗是否已请宿主 reopen（boot 窗过半触发，见下）：每次调用独立计数。
  let bootReopenRequested = false;
  topicsLoading.value = true;
  topicsError.value = "";
  try {
    let attempt = 0;
    for (;;) {
      let cause: unknown;
      try {
        const response = await kafkaApi.topicsList(true);
        if (seq !== loadTopicsSeq) return;
        topics.value = Array.isArray(response.topics) ? response.topics : [];
        bootTopicsLoaded = true;
        return;
      } catch (caught) {
        cause = caught;
      }
      const decision = decideConnectRetry({ cause, attempt, bootRestore });
      if (decision.kind === "fail") {
        if (seq === loadTopicsSeq) topicsError.value = cause instanceof Error ? cause.message : String(cause);
        return;
      }
      if (seq !== loadTopicsSeq) return;
      attempt = decision.attempt;
      // boot 窗过半仍未就绪 → 主动请宿主 reopen 一次：此前只被动等宿主
      // connect 重放晚到，重放丢失/宿主重启的场景窗内没有自愈出口，耗尽后
      // 只能落错误态靠手动重连。幂等安全（宿主重放 connect 在后端被短路
      // 去重，KAFKA-M3）；每窗只发一次——宿主重开是异步全流程（重推配置 +
      // connect），重发不加速反而叠加请求。
      if (bootRestore && attempt >= BOOT_RESTORE_REOPEN_FROM_ATTEMPT && !bootReopenRequested) {
        bootReopenRequested = true;
        void requestHostReopenConnection();
      }
      await new Promise((resolve) => setTimeout(resolve, decision.delayMs));
    }
  } finally {
    if (seq === loadTopicsSeq) {
      topicsLoading.value = false;
      // boot 窗口结束（成功或耗尽）后，后续手动刷新走手动窗口（3s×10，
      // 给「从 DBX 左侧连接列表重新打开」留操作时间）。
      bootTopicsLoaded = true;
    }
  }
}

// -- 手动重连 -------------------------------------------------------------------
// 「连接未就绪」（boot 恢复撞上宿主 connect 重放晚到 / 重试窗口耗尽落错误态）
// 的页内恢复出口：先请宿主按当前最新配置重开连接（宿主以打开连接的同款流程
// 重新下发配置并 connect，sidecar 注册表随之回填），再重试 topics 加载——
// loadTopics 的手动窗口（3s×10）给宿主重开/connect 重放留时间，重开后自愈。
// 旧宿主无 reopenConnection 方法也无 host.reopenConnection 路由：请求报错
// 静默忽略，行为退化为仅重试——用户从 DBX 左侧连接列表重新打开后轮询自愈。
async function requestHostReopenConnection() {
  if (!connectionId.value) return;
  try {
    const api = window.dbxPlugin;
    if (api.reopenConnection) await api.reopenConnection(connectionId.value);
    else await api.request("host.reopenConnection", { connectionId: connectionId.value });
  } catch {
    // 旧宿主无此方法。
  }
}

async function reconnectConnection() {
  await requestHostReopenConnection();
  void loadTopics();
}

// -- 断链自愈（传输看守，移植 ssh 的 useTerminalTransportWatch）---------------------
// web/docker 部署下浏览器↔宿主链路中断不产生任何 Kafka 事件（iframe 内 invoke
// 挂起、宿主事件停发），此前只有手动刷新/重连一个出口。useTransportWatch 用
// online/offline 即时信号 + 只读探测兜底（statuses：5s 间隔 / 8s 竞速超时 /
// 2s 同源可达性门），恢复时 reopen → 重拉策略 → 重拉 topics；StreamPanel 在
// 挂载中则补拉 status/会话清单并清背压缓冲。工作台未就绪（context 未到、无
// connectionId）不探测不恢复，避免启动期误判断链。
async function recoverFromTransportOutage() {
  await requestHostReopenConnection();
  void refreshBackendPolicy();
  void loadTopics();
  // StreamPanel 挂载中（访问过流式 tab）才有 ref：活跃会话补拉 status、会话
  // 清单重拉（reopen 可能重建/回收 sidecar 会话），随后把断链期间滞留在背压
  // 缓冲里的事件按序补发。
  streamRef.value?.recoverTransport();
  flushStreamEvents();
}

function selectTopic(topic: string) {
  selectedTopic.value = topic;
  // MCP UI 快照（M3）：topic 选中后上报（consume-bar 下拉/树选中同源）。
  uiIntentChannel.reportSnapshot({ panel: activePanel.value, topic: topic || undefined });
}

// 树快捷动作（对齐 Confluent IDE 右键打开 Producer/Consumer）：先保证 topic
// 选中（selectTopic 内含快照上报），再切到对应面板（produce=生产 / messages=消费）。
function openTopicPanel(topic: string, panel: PanelKey) {
  if (selectedTopic.value !== topic) selectTopic(topic);
  openPanel(panel);
}

// -- host bridge ------------------------------------------------------------------

// -- stream 事件背压（大数据量专项）--------------------------------------------
// 流面板不可见（未激活或 document.hidden）时暂停向 StreamPanel 转发流事件，
// 改入有界队列（丢最旧，镜像面板 MAX_ROWS 丢弃语义），可见后按序补发——
// 隐藏期间避免高频响应式追加与 display:none 下的无效 DOM 更新。
const STREAM_BUFFER_LIMIT = 800;
const pendingStreamEvents: Array<KafkaStreamMessagesEvent | KafkaStreamErrorEvent> = [];
let droppedStreamEvents = 0;
const documentHidden = ref(document.hidden);

const streamPanelHidden = computed(() => activePanel.value !== "stream" || documentHidden.value);

function onVisibilityChange() {
  documentHidden.value = document.hidden;
  if (!documentHidden.value) void nextTick(flushStreamEvents);
}

function forwardStreamEvent(params: KafkaStreamMessagesEvent | KafkaStreamErrorEvent) {
  if (streamPanelHidden.value) {
    if (pendingStreamEvents.length >= STREAM_BUFFER_LIMIT) {
      pendingStreamEvents.shift();
      droppedStreamEvents += 1;
    }
    pendingStreamEvents.push(params);
    return;
  }
  streamRef.value?.pushEvent(params);
}

function flushStreamEvents() {
  // 面板 ref 未就绪（首次挂载的渲染周期边界）时不消费缓冲，等挂载后补发；
  // 否则 shift 后静默丢弃（与下方缓冲丢弃可见化语义相悖）。
  while (pendingStreamEvents.length > 0 && streamRef.value && !streamPanelHidden.value) {
    streamRef.value.pushEvent(pendingStreamEvents.shift()!);
  }
  // 缓冲丢弃可见化（§8.3 遗留收口）：切走面板期间超出后台缓冲上限的事件此前
  // 只静默计数，用户回来后无从知晓丢了消息；按序补发完成后一次性提示。
  if (droppedStreamEvents > 0) {
    showNotice(t("stream.bufferDropped", { count: droppedStreamEvents }));
    droppedStreamEvents = 0;
  }
}

watch(activePanel, (next) => {
  // 切入 stream：刚挂载（首次访问）或 v-show 显示完成后补发缓冲事件。
  if (next === "stream" && !documentHidden.value) void nextTick(flushStreamEvents);
});

function handleEvent(event: DbxPluginEvent) {
  // env（locale/theme）由 shared/frontend/hostThemeRuntime 的订阅分发；
  // 此处只做窄化排除，后端事件走下方 method 分派。
  if (event.type === "env") return;
  if (event.method === "kafka/audit") {
    // 数据面：进入最近操作面板（denied/error 高亮）；即时反馈走横幅/通知。
    auditItems.value = pushAuditItem(auditItems.value, parseAuditEvent(event.params, auditSeq++, Date.now()));
    const result = String(event.params.result ?? "");
    if (result === "denied" || result === "error") {
      showError(`${event.params.action ?? "kafka"}: ${event.params.detail ?? result}`);
    }
    return;
  }
  if (event.method === "kafka/stream/messages" || event.method === "kafka/stream/error") {
    forwardStreamEvent(event.params as unknown as KafkaStreamMessagesEvent | KafkaStreamErrorEvent);
  }
}

function clearAuditFeed() {
  auditItems.value = [];
}

async function waitForHostApi(timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (!window.dbxPlugin && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 50));
  if (!window.dbxPlugin) throw new Error(t("hostApiUnavailable"));
  return window.dbxPlugin;
}

// 传输看守在 setup 期装配一次（retryInitialize 重跑 initialize 不再叠层）；
// 卸载清理在 composable 内的 onBeforeUnmount 成对完成。
useTransportWatch({
  shouldProbe: () => ready.value && Boolean(connectionId.value),
  probe: () => kafkaApi.connectionStatuses(),
  recover: recoverFromTransportOutage,
});

async function initialize() {
  const api = await waitForHostApi();
  // 桥已就绪，重建 intent 订阅（评审 M-1）：setup 期桥缺失时订阅从未挂上，
  // kafka/ui/intent 事件在此前会永久丢失。
  uiIntentChannel.stop();
  uiIntentChannel = useUiIntent("kafka", uiIntentHandlers);
  // 竞速超时兜底（评审 LOW-2）：宿主 request 挂起时界面此前永久 Loading
  // 且无错误出口——8s（与 waitForHostApi 同额）后取 ready/超时错误。
  hostContext.value = await Promise.any([
    api.ready,
    api.request<Record<string, unknown>>("host.getContext"),
    new Promise<Record<string, unknown>>((_, reject) =>
      setTimeout(() => reject(new Error(t("hostApiUnavailable"))), 8000),
    ),
  ]);
  setWorkbenchLocale(api.locale || "zh-CN");
  if (api.appearance) applyAppearance(api.appearance);
  else if (isDbxPluginTheme(api.theme)) applyAppearance(themeToAppearance(api.theme));
  // X-P2/P3/P4 收敛：env（locale/theme）+ context + appearance 订阅统一走
  // shared/frontend/hostThemeRuntime 单点（真桥无 onLocaleChange/onContextChange
  // 幽灵 API；onContext 旧桥回退 onContextChange；appearance 契约缺失时经
  // theme 通道兜底，两套不同时挂）。
  unsubscribeEnvironment.push(subscribeHostEnvironment<DbxPluginAppearance, DbxPluginTheme>(api, {
    onLocale: (next) => setWorkbenchLocale(next || "zh-CN"),
    onContext: (context) => {
      hostContext.value = context;
      syncConnectionContext();
    },
    onAppearance: applyAppearance,
    onTheme: (theme) => applyAppearance(themeToAppearance(theme)),
  }, { themeChannel: onHostThemeChange }));
  if (api.onEvent) unsubscribeEvent.push(api.onEvent(handleEvent));
  if (!connectionId.value) throw new Error(t("connectionMissing"));
  syncConnectionContext();
  ready.value = true;
  void loadTopics();
  void refreshBackendPolicy();
}

// 记录当前连接 id：宿主重推 context 时检测连接切换（评审 M2——此前只更新
// connectionId 与策略，面板 v-if 常驻旧连接数据，跨连接串台）。
let activeConnectionId = "";

function syncConnectionContext() {
  const switched = activeConnectionId !== "" && activeConnectionId !== connectionId.value;
  activeConnectionId = connectionId.value;
  setKafkaConnectionId(connectionId.value);
  void refreshBackendPolicy();
  if (!switched) return;
  // 换连接：旧连接的选中 topic、缓冲流事件与全部面板状态失效；重置面板
  // 注册表强制重建（Stream 会话/Monitor 采样随组件卸载停止），topics 重拉。
  pendingStreamEvents.length = 0;
  selectedTopic.value = "";
  visitedPanels.value = new Set<PanelKey>(["messages"]);
  activePanel.value = "messages";
  void loadTopics();
}

// 工作台统一使用自己的交互菜单；拦截原生 context menu，避免宿主/浏览器菜单
// 覆盖插件内容。使用捕获阶段是为了覆盖 teleport 到 body 的弹窗区域。
function preventNativeContextMenu(event: MouseEvent) {
  event.preventDefault();
}

onMounted(() => {
  document.addEventListener("visibilitychange", onVisibilityChange);
  document.addEventListener("contextmenu", preventNativeContextMenu, true);
  void initialize().catch((cause) => {
    initError.value = cause instanceof Error ? cause.message : String(cause);
  });
});

// 初始化失败恢复：宿主晚就绪 / context 缺 connectionId 此前永久停在错误行、
// 无出口。重跑前先摘旧订阅（initialize 每次都会重新注册 env/event 监听，
// 否则重试一次就叠一层回调），成功时 initError 已清空、ready 重新置位。
async function retryInitialize() {
  for (const dispose of [...unsubscribeEnvironment, ...unsubscribeEvent]) dispose();
  unsubscribeEnvironment.length = 0;
  unsubscribeEvent.length = 0;
  initError.value = "";
  try {
    await initialize();
  } catch (cause) {
    initError.value = cause instanceof Error ? cause.message : String(cause);
  }
}

onBeforeUnmount(() => {
  document.removeEventListener("visibilitychange", onVisibilityChange);
  document.removeEventListener("contextmenu", preventNativeContextMenu, true);
  // 连接弹窗 keydown 由 ConnectionsPanel 自管（open watch 成对挂摘，
  // H-1 回归后壳层不再持有监听）。
  window.clearTimeout(noticeTimer);
  uiIntentChannel.stop();
  // 取消未决的 topics 重试循环（boot/手动窗口可能还有几十秒的定时睡眠）。
  loadTopicsSeq++;
  for (const dispose of [...unsubscribeEnvironment, ...unsubscribeEvent]) dispose();
});
</script>

<template>
  <div class="workbench">
    <header class="toolbar" :style="toolbarStyle">
      <div class="identity">
        <span class="connection-color" :style="connection.color ? { background: connection.color } : undefined" />
        <strong :title="connectionIdentity">{{ connectionIdentity }}</strong>
        <span v-if="!canWrite" class="read-only-badge">{{ t("readOnly") }}</span>
        <span v-if="!canDelete" class="read-only-badge">{{ t("noDelete") }}</span>
      </div>
      <div class="toolbar-actions">
        <button class="toolbar-button" :disabled="!ready" :title="t('connections.title')" @click="connectionsOpen = true">
          <Network class="icon-cyan" aria-hidden="true" /><span>{{ t("connections.title") }}</span>
        </button>
        <span class="toolbar-separator" />
        <button class="icon-button" :disabled="!ready" :title="t('refresh')" @click="loadTopics">
          <RefreshCw aria-hidden="true" />
        </button>
      </div>
    </header>

    <div v-if="initError" class="tree-state">
      <span>{{ initError }}</span>
      <button type="button" class="qb-add" data-testid="init-retry" @click="retryInitialize">{{ t("retry") }}</button>
    </div>
    <div v-else-if="!ready" class="tree-state">{{ t("tree.loading") }}</div>

    <template v-else>
      <nav class="tab-bar">
        <button type="button" :class="{ 'is-active': activePanel === 'messages' }" @click="openPanel('messages')">{{ t("tabs.messages") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'stream' }" @click="openPanel('stream')">{{ t("tabs.stream") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'produce' }" @click="openPanel('produce')">{{ t("tabs.produce") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'topics' }" @click="openPanel('topics')">{{ t("tabs.topics") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'groups' }" @click="openPanel('groups')">{{ t("tabs.groups") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'connect' }" @click="connectTopicFilter = ''; openPanel('connect')">{{ t("connect.title") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'ksql' }" @click="openPanel('ksql')">{{ t("ksql.title") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'brokers' }" @click="openPanel('brokers')">{{ t("tabs.brokers") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'acls' }" @click="openPanel('acls')">{{ t("tabs.acls") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'schemas' }" @click="openPanel('schemas')">{{ t("tabs.schemas") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'monitor' }" @click="openPanel('monitor')">{{ t("tabs.monitor") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'metrics' }" @click="openPanel('metrics')">{{ t("metrics.title") }}</button>
        <button type="button" :class="{ 'is-active': activePanel === 'admin' }" @click="openPanel('admin')">{{ t("admin.tab") }}</button>
        <span class="tab-spacer" />
        <span v-if="selectedTopic" class="badge" :title="selectedTopic">{{ selectedTopic }}</span>
      </nav>

      <div class="panes">
        <TopicTree
          :topics="topics"
          :loading="topicsLoading"
          :error="topicsError"
          :selected-topic="selectedTopic"
          @refresh="loadTopics"
          @select="selectTopic"
          @open-produce="(topic) => openTopicPanel(topic, 'produce')"
          @open-consume="(topic) => openTopicPanel(topic, 'messages')"
          @reconnect="reconnectConnection"
        />
        <div class="divider" />
        <main class="main-pane">
          <MessagesPanel
            ref="messagesRef"
            v-show="activePanel === 'messages'"
            :topic="selectedTopic"
            :topics="topics"
            :can-write="canWrite"
            :sr-provider="srProvider"
            @select-topic="selectTopic"
            @error="showError"
            @notify="showNotice"
          />
          <StreamPanel
            v-if="hasVisited('stream')"
            v-show="activePanel === 'stream'"
            ref="streamRef"
            @vue:mounted="flushStreamEvents"
            :topic="selectedTopic"
            :can-write="canWrite"
            :sr-provider="srProvider"
            @error="showError"
            @notify="showNotice"
          />
          <ProducePanel
            v-if="hasVisited('produce')"
            v-show="activePanel === 'produce'"
            :topic="selectedTopic"
            :can-write="canWrite"
            :sr-provider="srProvider"
            :partition-count="selectedTopicPartitionCount"
            @error="showError"
            @notify="showNotice"
          />
          <TopicsPanel
            v-if="hasVisited('topics')"
            v-show="activePanel === 'topics'"
            :topics="topics"
            :loading="topicsLoading"
            :error="topicsError"
            :can-write="canWrite"
            :can-delete="canDelete"
            @error="showError"
            @notify="showNotice"
            @open-connect="openConnectForTopic"
            @open-admin="openAdminForTopic"
            @refresh="loadTopics"
          />
          <ConnectPanel v-if="hasVisited('connect')" v-show="activePanel === 'connect'" :can-write="canWrite" :can-delete="canDelete" :topic-filter="connectTopicFilter" @clear-filter="connectTopicFilter = ''" @open-topic="openConnectTopic" @open-group="openConnectGroup" @error="showError" @notify="showNotice" />
          <KsqlPanel v-if="hasVisited('ksql')" v-show="activePanel === 'ksql'" :can-write="canWrite" :can-delete="canDelete" @open-topic="openConnectTopic" @error="showError" @notify="showNotice" />
          <GroupsPanel :requested-group="requestedGroup" v-if="hasVisited('groups')" v-show="activePanel === 'groups'" :can-write="canWrite" :can-delete="canDelete" @error="showError" @notify="showNotice" />
          <BrokersPanel v-if="hasVisited('brokers')" v-show="activePanel === 'brokers'" @error="showError" />
          <AclsPanel v-if="hasVisited('acls')" v-show="activePanel === 'acls'" :can-write="canWrite" :can-delete="canDelete" @error="showError" @notify="showNotice" />
          <SchemasPanel
            v-if="hasVisited('schemas')"
            v-show="activePanel === 'schemas'"
            :can-write="canWrite"
            :can-delete="canDelete"
            :sr-provider="srProvider"
            @error="showError"
            @notify="showNotice"
          />
          <AdminPanel
            v-if="hasVisited('admin')"
            v-show="activePanel === 'admin'"
            :topics="topics"
            :can-write="canWrite"
            :can-delete="canDelete"
            :requested-topic="adminTopic"
            @error="showError"
            @notify="showNotice"
            @topics-changed="loadTopics"
          />
          <MetricsPanel v-if="hasVisited('metrics')" v-show="activePanel === 'metrics'" @error="showError" @notify="showNotice" />
          <MonitorPanel v-if="hasVisited('monitor')" v-show="activePanel === 'monitor'" @error="showError" @notify="showNotice" @alert="showError" />
          <AuditFeedPanel :items="auditItems" @clear="clearAuditFeed" />
        </main>
      </div>
    </template>

    <!-- P2-24：异步到达的错误/成功通知对读屏可感知——error 用 role="alert"
         （隐含 assertive live），notice 用 role="status"（polite），与
         ProducePanel 成功条既有约定收敛一致。 -->
    <div v-if="kafkaError" class="error-banner" role="alert">
      <span :title="kafkaErrorDetail || kafkaError">{{ kafkaError }}</span>
      <button type="button" @click="dismissError">✕</button>
    </div>
    <div v-if="notice" class="notice" role="status" aria-live="polite">{{ notice }}</div>

    <ConnectionsPanel :open="connectionsOpen" :disabled="!ready" :connection="connection as unknown as Record<string, unknown>" @close="connectionsOpen = false" @error="showError" />
  </div>
</template>
