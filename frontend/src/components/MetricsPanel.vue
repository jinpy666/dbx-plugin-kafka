<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { RefreshCw } from "@lucide/vue";
import { kafkaApi, type BrokerMetrics, type GraphDescription, type KafkaBroker, type MetricSample, type MetricsSettings, type PrometheusQueryResponse, type PrometheusSeries } from "../lib/api";
import { t } from "../lib/i18n";
import { formatBytes, formatTimestamp } from "../lib/adminFormat";
import { saveTextFile } from "../lib/download";

type Section = "cluster" | "brokers" | "graphs";
const PERIODS = ["PT1H", "PT6H", "P1D", "P7D", "P30D"] as const;
const PERIOD_MS: Record<string, number> = { PT1H: 3_600_000, PT6H: 21_600_000, P1D: 86_400_000, P7D: 604_800_000, P30D: 2_592_000_000 };
const COLORS = ["#2563eb", "#dc2626", "#16a34a", "#d97706", "#7c3aed", "#0891b2", "#db2777", "#65a30d"];
const ROW_LIMIT = 2000;

const emit = defineEmits<{ (e: "error", message: string): void; (e: "notify", message: string): void }>();

const section = ref<Section>("cluster");
const settings = ref<MetricsSettings | null>(null);
const loading = ref(false);
const busy = ref(false);
const filter = ref("");
const nameFilter = ref("");

const clusterSamples = ref<MetricSample[]>([]);
const collectedAt = ref(0);

const brokers = ref<KafkaBroker[]>([]);
const brokerId = ref<number | null>(null);
const broker = ref<BrokerMetrics | null>(null);

const graphs = ref<GraphDescription[]>([]);
const graphId = ref("");
const graphParams = ref<Record<string, string>>({});
const period = ref<string>("P7D");
const graphResult = ref<PrometheusQueryResponse | null>(null);

function message(error: unknown) { return error instanceof Error ? error.message : String(error); }
function labelText(labels?: Record<string, string>) {
  return Object.entries(labels ?? {}).sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => `${k}="${v}"`).join(", ");
}
function valueText(value: number | string) {
  return typeof value === "number" ? (Number.isInteger(value) ? String(value) : value.toPrecision(6).replace(/\.?0+$/, "")) : value;
}

const activeSamples = computed(() => section.value === "brokers" ? broker.value?.metrics ?? [] : clusterSamples.value);
const metricNames = computed(() => [...new Set(activeSamples.value.map(sample => sample.name))].sort());
const filtered = computed(() => {
  const needle = filter.value.toLowerCase();
  return activeSamples.value.filter(sample => (!nameFilter.value || sample.name === nameFilter.value)
    && (!needle || sample.name.toLowerCase().includes(needle) || labelText(sample.labels).toLowerCase().includes(needle)));
});
const visibleRows = computed(() => filtered.value.slice(0, ROW_LIMIT));
const selectedGraph = computed(() => graphs.value.find(graph => graph.id === graphId.value));
const configuredText = computed(() => {
  const s = settings.value;
  const none = t("metrics.notConfigured");
  return t("metrics.configured", {
    scrape: s?.scrape ? `:${s.scrape.port}${s.scrape.path ?? ""}` : none,
    prometheus: s?.prometheus ? `${s.prometheus.url} (cluster="${s.clusterLabel}")` : none,
    pushgateway: s?.pushgateway ? s.pushgateway.url : none,
  });
});

async function loadSettings() {
  try { settings.value = await kafkaApi.metricsSettings(); } catch (error) { emit("error", message(error)); }
}
async function loadCluster() {
  loading.value = true;
  try {
    const result = await kafkaApi.clusterMetrics();
    clusterSamples.value = result.metrics ?? [];
    collectedAt.value = result.collectedAt;
  } catch (error) { emit("error", message(error)); } finally { loading.value = false; }
}
async function loadBrokers() {
  try {
    brokers.value = (await kafkaApi.brokersList()).brokers ?? [];
    if (brokerId.value === null && brokers.value.length) brokerId.value = brokers.value[0].nodeId;
  } catch (error) { emit("error", message(error)); }
}
async function loadBroker() {
  if (brokerId.value === null) return;
  loading.value = true;
  broker.value = null;
  try { broker.value = await kafkaApi.brokerMetrics(brokerId.value); } catch (error) { emit("error", message(error)); } finally { loading.value = false; }
}
async function loadGraphs() {
  try {
    graphs.value = (await kafkaApi.graphsList()).graphs ?? [];
    if (!graphs.value.some(graph => graph.id === graphId.value)) graphId.value = graphs.value[0]?.id ?? "";
  } catch (error) { emit("error", message(error)); }
}
async function loadGraph() {
  const graph = selectedGraph.value;
  if (!graph) return;
  loading.value = true;
  graphResult.value = null;
  try {
    const params: Record<string, string> = {};
    for (const p of graph.parameters ?? []) params[p.name] = graphParams.value[p.name] ?? "";
    const to = new Date();
    const from = graph.type === "range" ? new Date(to.getTime() - (PERIOD_MS[period.value] ?? PERIOD_MS.P7D)) : undefined;
    graphResult.value = await kafkaApi.graphData(graph.id, params, from?.toISOString(), to.toISOString());
  } catch (error) { emit("error", message(error)); } finally { loading.value = false; }
}
async function exportProm() {
  busy.value = true;
  try {
    const result = await kafkaApi.exportMetrics();
    const outcome = await saveTextFile("kafka-metrics.prom", "text/plain", result.text);
    if (outcome.mode !== "canceled") emit("notify", t("metrics.exported", { count: result.count }));
    if (result.warnings?.length) emit("error", t("metrics.warnings", { list: result.warnings.join("; ") }));
  } catch (error) { emit("error", message(error)); } finally { busy.value = false; }
}
async function push() {
  busy.value = true;
  try {
    const result = await kafkaApi.pushMetrics();
    emit("notify", t("metrics.pushed", { count: result.pushed }));
    if (result.warnings?.length) emit("error", t("metrics.warnings", { list: result.warnings.join("; ") }));
  } catch (error) { emit("error", message(error)); } finally { busy.value = false; }
}
function refresh() {
  if (section.value === "cluster") loadCluster();
  else if (section.value === "brokers") loadBroker();
  else loadGraph();
}

// --- chart ------------------------------------------------------------------
const W = 720, H = 240, PAD = 44;
const series = computed<PrometheusSeries[]>(() => {
  const data = graphResult.value?.data;
  return data && Array.isArray(data.result) && (data.resultType === "matrix" || data.resultType === "vector") ? data.result as PrometheusSeries[] : [];
});
const chart = computed(() => {
  if (graphResult.value?.data?.resultType !== "matrix") return null;
  const lines = series.value.map(s => (s.values ?? []).map(([ts, v]) => [ts, Number(v)] as [number, number]).filter(([, v]) => Number.isFinite(v)));
  const points = lines.flat();
  if (!points.length) return null;
  const xs = points.map(([x]) => x), ys = points.map(([, y]) => y);
  const x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(0, ...ys), y1 = Math.max(...ys);
  const sx = (x: number) => PAD + (x1 === x0 ? 0.5 : (x - x0) / (x1 - x0)) * (W - PAD - 8);
  const sy = (y: number) => H - 20 - (y1 === y0 ? 0.5 : (y - y0) / (y1 - y0)) * (H - 30);
  return {
    paths: lines.map((line, i) => ({ d: line.map(([x, y], j) => `${j ? "L" : "M"}${sx(x).toFixed(1)},${sy(y).toFixed(1)}`).join(" "), color: COLORS[i % COLORS.length] })),
    yMax: valueText(y1), yMin: valueText(y0),
    xFrom: formatTimestamp(x0 * 1000), xTo: formatTimestamp(x1 * 1000),
  };
});

watch(section, value => {
  filter.value = ""; nameFilter.value = "";
  if (value === "cluster" && !clusterSamples.value.length) loadCluster();
  if (value === "brokers" && !brokers.value.length) loadBrokers().then(loadBroker);
  if (value === "graphs" && !graphs.value.length) loadGraphs();
});
watch(brokerId, (value, old) => { if (old !== null && value !== null) loadBroker(); });
watch(graphId, () => { graphParams.value = {}; graphResult.value = null; const graph = selectedGraph.value; if (graph?.defaultPeriod && PERIODS.includes(graph.defaultPeriod as typeof PERIODS[number])) period.value = graph.defaultPeriod; });
onMounted(() => { loadSettings(); loadCluster(); });
</script>

<template>
  <section class="section-block panel-fill metrics-panel">
    <div class="result-meta">
      <span class="inline-actions">
        <button v-for="item in (['cluster', 'brokers', 'graphs'] as Section[])" :key="item" type="button" :data-section="item" :class="{ 'is-active': section === item }" @click="section = item">{{ t(`metrics.${item}`) }}</button>
      </span>
      <span class="hint" data-testid="metrics-configured">{{ configuredText }}</span>
      <span class="tab-spacer" />
      <button type="button" class="icon-button" :title="t('refresh')" :disabled="loading" @click="refresh"><RefreshCw :class="{ spinning: loading }" /></button>
    </div>
    <p v-if="settings && !settings.scrape && !settings.prometheus && !settings.pushgateway" class="hint">{{ t('metrics.setup') }}</p>

    <div v-if="section === 'cluster'" class="result-meta">
      <span v-if="collectedAt" class="hint">{{ t('metrics.collectedAt', { time: formatTimestamp(collectedAt) }) }}</span>
      <span class="inline-actions">
        <button type="button" data-action="export" :disabled="busy" @click="exportProm">{{ t('metrics.exportProm') }}</button>
        <button v-if="settings?.pushgateway" type="button" data-action="push" :disabled="busy" @click="push">{{ t('metrics.push') }}</button>
      </span>
    </div>

    <template v-if="section === 'brokers'">
      <div class="result-meta">
        <label>{{ t('metrics.broker') }} <select v-model="brokerId" :aria-label="t('metrics.broker')"><option v-for="item in brokers" :key="item.nodeId" :value="item.nodeId">{{ item.nodeId }} · {{ item.host }}:{{ item.port }}</option></select></label>
      </div>
      <dl v-if="broker" class="broker-stats" data-testid="broker-stats">
        <div><dt>{{ t('metrics.segmentSize') }}</dt><dd>{{ broker.segmentSize === undefined ? '—' : formatBytes(broker.segmentSize) }}</dd></div>
        <div><dt>{{ t('metrics.segmentCount') }}</dt><dd>{{ broker.segmentCount ?? '—' }}</dd></div>
        <div><dt>{{ t('metrics.bytesIn') }}</dt><dd>{{ broker.bytesInPerSec === undefined ? '—' : formatBytes(broker.bytesInPerSec) }}</dd></div>
        <div><dt>{{ t('metrics.bytesOut') }}</dt><dd>{{ broker.bytesOutPerSec === undefined ? '—' : formatBytes(broker.bytesOutPerSec) }}</dd></div>
      </dl>
      <p v-if="broker && !settings?.scrape" class="hint">{{ t('metrics.noScrape') }}</p>
      <p v-if="broker?.error" class="hint error-text" role="alert">{{ t('metrics.scrapeFailed', { error: broker.error }) }}</p>
    </template>

    <template v-if="section !== 'graphs'">
      <div class="result-meta">
        <input v-model="filter" :placeholder="t('metrics.filter')" :aria-label="t('metrics.filter')" />
        <select v-model="nameFilter" :aria-label="t('metrics.name')"><option value="">{{ t('metrics.allNames') }}</option><option v-for="name in metricNames" :key="name" :value="name">{{ name }}</option></select>
        <span role="status">{{ filtered.length }}<template v-if="filtered.length > visibleRows.length"> ({{ visibleRows.length }})</template></span>
      </div>
      <div class="metrics-scroll">
        <table class="metrics-table" data-testid="metrics-table">
          <thead><tr><th>{{ t('metrics.name') }}</th><th>{{ t('metrics.labels') }}</th><th>{{ t('metrics.value') }}</th></tr></thead>
          <tbody>
            <tr v-for="(sample, index) in visibleRows" :key="index"><td class="mono">{{ sample.name }}</td><td class="mono">{{ labelText(sample.labels) }}</td><td class="num">{{ valueText(sample.value) }}</td></tr>
            <tr v-if="!loading && !visibleRows.length"><td colspan="3" class="empty">{{ t('metrics.noData') }}</td></tr>
          </tbody>
        </table>
      </div>
    </template>

    <template v-else>
      <p v-if="!graphs.length" class="hint">{{ t('metrics.noGraphs') }}</p>
      <template v-else>
        <div class="result-meta">
          <label>{{ t('metrics.graph') }} <select v-model="graphId" data-testid="graph-select"><option v-for="graph in graphs" :key="graph.id" :value="graph.id">{{ graph.id }}</option></select></label>
          <label v-for="param in selectedGraph?.parameters ?? []" :key="param.name">{{ param.name }} <input v-model="graphParams[param.name]" :data-param="param.name" /></label>
          <label v-if="selectedGraph?.type === 'range'">{{ t('metrics.period') }} <select v-model="period"><option v-for="item in PERIODS" :key="item" :value="item">{{ t(`metrics.periods.${item}`) }}</option></select></label>
          <button type="button" data-action="load-graph" :disabled="loading || !selectedGraph" @click="loadGraph">{{ t('metrics.load') }}</button>
        </div>
        <p v-if="graphResult?.status === 'error'" class="hint error-text" role="alert">{{ t('metrics.queryError', { error: graphResult.error ?? graphResult.errorType ?? '' }) }}</p>
        <figure v-if="chart" class="chart" data-testid="graph-chart">
          <svg :viewBox="`0 0 ${W} ${H}`" role="img" :aria-label="selectedGraph?.id">
            <line :x1="PAD" :y1="H - 20" :x2="W - 8" :y2="H - 20" class="axis" />
            <line :x1="PAD" y1="10" :x2="PAD" :y2="H - 20" class="axis" />
            <text :x="PAD - 4" y="16" text-anchor="end">{{ chart.yMax }}</text>
            <text :x="PAD - 4" :y="H - 20" text-anchor="end">{{ chart.yMin }}</text>
            <text :x="PAD" :y="H - 4">{{ chart.xFrom }}</text>
            <text :x="W - 8" :y="H - 4" text-anchor="end">{{ chart.xTo }}</text>
            <path v-for="(path, index) in chart.paths" :key="index" :d="path.d" :stroke="path.color" fill="none" stroke-width="1.5" />
          </svg>
        </figure>
        <table v-if="graphResult?.status === 'success'" class="metrics-table" data-testid="graph-series">
          <thead><tr><th>{{ t('metrics.series') }}</th><th>{{ t('metrics.value') }}</th></tr></thead>
          <tbody>
            <tr v-for="(item, index) in series" :key="index">
              <td class="mono"><span v-if="chart" class="swatch" :style="{ background: COLORS[index % COLORS.length] }" />{{ labelText(item.metric) }}</td>
              <td class="num">{{ item.value ? item.value[1] : item.values?.length ? item.values[item.values.length - 1][1] : '' }}</td>
            </tr>
            <tr v-if="!series.length"><td colspan="2" class="empty">{{ t('metrics.noData') }}</td></tr>
          </tbody>
        </table>
      </template>
    </template>
  </section>
</template>

<style scoped>
.metrics-panel { gap: 10px; overflow: auto; }
.metrics-scroll { max-height: 55vh; overflow: auto; }
.metrics-table { width: 100%; border-collapse: collapse; font-size: 12px; }
.metrics-table th, .metrics-table td { padding: 5px 8px; text-align: left; border-bottom: 1px solid var(--border); overflow-wrap: anywhere; vertical-align: top; }
.metrics-table th { color: var(--muted-foreground); font-weight: 600; }
.num { text-align: right !important; font-variant-numeric: tabular-nums; white-space: nowrap; }
.mono { font-family: monospace; }
.broker-stats { display: flex; flex-wrap: wrap; gap: 16px; margin: 0; }
.broker-stats dt { color: var(--muted-foreground); font-size: 11px; }
.broker-stats dd { margin: 0; font-weight: 600; }
.chart { margin: 0; }
.chart svg { width: 100%; max-height: 280px; }
.chart text { font-size: 10px; fill: var(--muted-foreground); }
.axis { stroke: var(--border); }
.swatch { display: inline-block; width: 10px; height: 10px; margin-right: 6px; border-radius: 2px; }
.error-text { color: var(--destructive, #c62828); }
.is-active { background: color-mix(in srgb, var(--primary) 18%, var(--background)) !important; }
.tab-spacer { flex: 1; }
label { display: flex; align-items: center; gap: 8px; }
button:not(.icon-button) { border: 1px solid var(--border); border-radius: 4px; background: var(--background); color: var(--foreground); padding: 5px 8px; font: inherit; }
button:not(:disabled):hover { background: color-mix(in srgb, var(--primary) 12%, var(--background)); }
button:disabled { cursor: not-allowed; opacity: .45; }
input, select { border: 1px solid var(--border); border-radius: 4px; background: var(--background); color: var(--foreground); padding: 5px 8px; font: inherit; }
button:focus-visible, input:focus-visible, select:focus-visible { outline: 2px solid var(--primary); outline-offset: 2px; }
</style>
