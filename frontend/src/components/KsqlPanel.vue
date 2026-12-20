<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { RefreshCw } from "@lucide/vue";
import { kafkaApi, type KsqlExecuteResult, type KsqlServer, type KsqlServerInfo, type KsqlSource } from "../lib/api";
import { t } from "../lib/i18n";

type View = "query" | "streams" | "tables";
const READ_KEYWORDS = new Set(["SELECT", "PRINT", "SHOW", "LIST", "DESCRIBE", "EXPLAIN", "ASSERT"]);

const props = defineProps<{ canWrite: boolean; canDelete: boolean }>();
const emit = defineEmits<{ (e: "error", message: string): void; (e: "notify", message: string): void; (e: "open-topic", topic: string): void }>();

const servers = ref<KsqlServer[]>([]);
const server = ref("");
const info = ref<KsqlServerInfo | null>(null);
const view = ref<View>("query");
const statement = ref("SHOW STREAMS;");
const propertiesText = ref("");
const maxRows = ref(100);
const timeoutSeconds = ref(15);
const confirmTarget = ref("");
const running = ref(false);
const result = ref<KsqlExecuteResult | null>(null);
const sources = ref<KsqlSource[]>([]);
const loading = ref(false);
const search = ref("");

/** Mirrors the backend classifier closely enough to gate the button; the backend stays authoritative. */
const parsed = computed(() => {
  const text = statement.value.replace(/\/\*[\s\S]*?\*\//g, " ").replace(/--[^\n]*/g, " ").trim();
  const words = text.split(/[\s;(]+/).filter(Boolean);
  const keyword = (words[0] ?? "").toUpperCase();
  let target = "";
  if (keyword === "DROP") {
    let rest = words.slice(1);
    if (rest[0]?.toUpperCase() === "SOURCE") rest = rest.slice(1);
    rest = rest.slice(1);
    if (rest[0]?.toUpperCase() === "IF" && rest[1]?.toUpperCase() === "EXISTS") rest = rest.slice(2);
    target = (rest[0] ?? "").replace(/`/g, "");
  } else if (keyword === "TERMINATE") {
    let rest = words.slice(1);
    // `TERMINATE QUERY <id>`: QUERY is only a modifier; the object to confirm is the id (backend classifier parity).
    if (rest.length > 1 && rest[0]?.toUpperCase() === "QUERY") rest = rest.slice(1);
    target = (rest[0] ?? "").replace(/`/g, "");
  }
  const destroy = keyword === "DROP" || keyword === "TERMINATE";
  return { keyword, write: !!keyword && !READ_KEYWORDS.has(keyword), destroy, target };
});
const properties = computed<Record<string, string> | null>(() => {
  if (!propertiesText.value.trim()) return {};
  try {
    const value = JSON.parse(propertiesText.value);
    if (!value || typeof value !== "object" || Array.isArray(value) || Object.values(value).some(item => typeof item !== "string")) return null;
    return value as Record<string, string>;
  } catch { return null; }
});
const blockedReason = computed(() => {
  if (parsed.value.write && !props.canWrite) return t("ksql.readOnlyHint");
  if (parsed.value.destroy && !props.canDelete) return t("ksql.deleteHint");
  return "";
});
const canExecute = computed(() => !!server.value && !!parsed.value.keyword && !running.value && !blockedReason.value && properties.value !== null
  && (!parsed.value.destroy || (!!parsed.value.target && confirmTarget.value === parsed.value.target)));
const visibleSources = computed(() => {
  const needle = search.value.toLowerCase();
  return sources.value.filter(row => !needle || [row.name, row.topic, row.keyFormat, row.valueFormat].some(value => value?.toLowerCase().includes(needle)));
});

function message(error: unknown) { return error instanceof Error ? error.message : String(error); }
function cell(value: unknown) {
  if (value === null || value === undefined) return "";
  return typeof value === "object" ? JSON.stringify(value) : String(value);
}

async function loadServers() {
  try {
    servers.value = (await kafkaApi.ksqlServers()).servers ?? [];
    if (!servers.value.some(item => item.name === server.value)) server.value = servers.value[0]?.name ?? "";
  } catch (error) { emit("error", message(error)); }
}
async function loadInfo() {
  info.value = null;
  if (!server.value) return;
  try { info.value = await kafkaApi.ksqlInfo(server.value); } catch (error) { emit("error", message(error)); }
}
async function loadSources() {
  if (!server.value || view.value === "query") return;
  loading.value = true;
  sources.value = [];
  try {
    sources.value = view.value === "streams" ? (await kafkaApi.ksqlStreams(server.value)).streams : (await kafkaApi.ksqlTables(server.value)).tables;
  } catch (error) { emit("error", message(error)); } finally { loading.value = false; }
}
async function execute() {
  if (!canExecute.value) return;
  running.value = true;
  result.value = null;
  try {
    result.value = await kafkaApi.ksqlExecute(server.value, statement.value, {
      streamsProperties: properties.value ?? {}, maxRows: maxRows.value, timeoutMs: timeoutSeconds.value * 1000,
      ...(parsed.value.destroy ? { confirmTarget: confirmTarget.value } : {}),
    });
    if (parsed.value.write && !result.value.tables.some(table => table.error)) emit("notify", t("ksql.done"));
    confirmTarget.value = "";
  } catch (error) { emit("error", message(error)); } finally { running.value = false; }
}
function querySource(row: KsqlSource) {
  // Same shortcut kafbat offers from the stream/table list.
  statement.value = `SELECT * FROM \`${row.name}\` EMIT CHANGES;`;
  propertiesText.value = JSON.stringify({ "auto.offset.reset": "earliest" });
  view.value = "query";
}
function clear() { statement.value = ""; result.value = null; confirmTarget.value = ""; }
function refresh() { loadInfo(); loadSources(); }

watch(server, () => { result.value = null; loadInfo(); loadSources(); });
watch(view, loadSources);
onMounted(loadServers);
</script>

<template>
  <section class="section-block panel-fill ksql-panel">
    <div class="result-meta">
      <label>{{ t('ksql.server') }} <select v-model="server" :aria-label="t('ksql.server')"><option v-for="item in servers" :key="item.name" :value="item.name">{{ item.name }}</option></select></label>
      <span v-if="info" class="badge" data-testid="ksql-info">{{ t('ksql.info', { version: info.version, status: info.serverStatus || '—' }) }}</span>
      <span class="inline-actions">
        <button v-for="item in (['query', 'streams', 'tables'] as View[])" :key="item" type="button" :data-view="item" :class="{ 'is-active': view === item }" :disabled="!server" @click="view = item">{{ t(`ksql.${item}`) }}</button>
        <button type="button" class="icon-button" :title="t('refresh')" :disabled="!server || loading" @click="refresh"><RefreshCw :class="{ spinning: loading }" /></button>
      </span>
    </div>
    <p v-if="servers.length === 0" class="empty">{{ t('ksql.setup') }}</p>
    <template v-else-if="view === 'query'">
      <label class="stacked">{{ t('ksql.statement') }}
        <textarea v-model="statement" data-testid="ksql-statement" rows="6" spellcheck="false" @keydown.ctrl.enter.prevent="execute" @keydown.meta.enter.prevent="execute" />
      </label>
      <label class="stacked">{{ t('ksql.properties') }}
        <textarea v-model="propertiesText" data-testid="ksql-properties" rows="2" spellcheck="false" placeholder='{"auto.offset.reset":"earliest"}' />
      </label>
      <p v-if="properties === null" class="hint error-text" role="alert">{{ t('ksql.propertiesInvalid') }}</p>
      <div class="result-meta">
        <label>{{ t('ksql.maxRows') }} <input v-model.number="maxRows" type="number" min="1" max="1000" /></label>
        <label>{{ t('ksql.timeout') }} <input v-model.number="timeoutSeconds" type="number" min="1" max="120" /></label>
        <label v-if="parsed.destroy && !blockedReason">{{ t('ksql.confirmTarget', { target: parsed.target, verb: parsed.keyword }) }} <input v-model="confirmTarget" data-testid="ksql-confirm" /></label>
        <span class="inline-actions">
          <button type="button" data-action="execute" :disabled="!canExecute" @click="execute">{{ running ? t('ksql.running') : t('ksql.execute') }}</button>
          <button type="button" :disabled="running" @click="clear">{{ t('ksql.clear') }}</button>
        </span>
      </div>
      <p v-if="blockedReason" class="hint" role="status" data-testid="ksql-blocked">{{ blockedReason }}</p>
      <div v-if="result" class="ksql-results" data-testid="ksql-result">
        <p class="hint">{{ result.statement }} · {{ t('ksql.duration', { ms: result.durationMs }) }}<span v-if="result.truncated" class="badge badge-warn" data-testid="ksql-truncated">{{ t('ksql.truncated') }}</span></p>
        <div v-for="(table, index) in result.tables" :key="index" class="ksql-table-block" :class="{ 'is-error': table.error }">
          <h4>{{ table.header }}</h4>
          <div class="ksql-scroll">
            <table class="ksql-table">
              <thead><tr><th v-for="column in table.columnNames" :key="column">{{ column }}</th></tr></thead>
              <tbody>
                <tr v-for="(row, rowIndex) in table.values" :key="rowIndex"><td v-for="(value, column) in row" :key="column">{{ cell(value) }}</td></tr>
                <tr v-if="!table.values.length"><td :colspan="Math.max(1, table.columnNames.length)" class="empty">{{ t('ksql.noRows') }}</td></tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </template>
    <template v-else>
      <div class="result-meta">
        <input v-model="search" :placeholder="t('ksql.search')" :aria-label="t('ksql.search')" />
        <span role="status">{{ loading ? t('tree.loading') : visibleSources.length }}</span>
      </div>
      <div class="ksql-scroll">
        <table class="ksql-table" data-testid="ksql-sources">
          <thead><tr><th>{{ t('ksql.name') }}</th><th>{{ t('ksql.topic') }}</th><th>{{ t('ksql.keyFormat') }}</th><th>{{ t('ksql.valueFormat') }}</th><th v-if="view === 'tables'">{{ t('ksql.windowed') }}</th><th /></tr></thead>
          <tbody>
            <tr v-for="row in visibleSources" :key="row.name">
              <td class="mono">{{ row.name }}</td>
              <td><button type="button" class="link-button" @click="emit('open-topic', row.topic)">{{ row.topic }}</button></td>
              <td>{{ row.keyFormat }}</td><td>{{ row.valueFormat }}</td>
              <td v-if="view === 'tables'">{{ row.isWindowed ? '✓' : '' }}</td>
              <td><button type="button" data-action="query-source" @click="querySource(row)">{{ t('ksql.queryAction') }}</button></td>
            </tr>
            <tr v-if="!loading && !visibleSources.length"><td colspan="6" class="empty">{{ t('ksql.empty') }}</td></tr>
          </tbody>
        </table>
      </div>
    </template>
  </section>
</template>

<style scoped>
.ksql-panel { gap: 10px; overflow: auto; }
.stacked { display: flex; flex-direction: column; align-items: stretch; gap: 4px; }
.stacked textarea { width: 100%; resize: vertical; font-family: monospace; }
.ksql-scroll { max-height: 50vh; overflow: auto; }
.ksql-table { width: 100%; border-collapse: collapse; font-size: 12px; }
.ksql-table th, .ksql-table td { padding: 6px 8px; text-align: left; border-bottom: 1px solid var(--border); overflow-wrap: anywhere; vertical-align: top; }
.ksql-table th { color: var(--muted-foreground); font-weight: 600; }
.ksql-table-block h4 { margin: 8px 0 4px; font-size: 12px; }
.ksql-table-block.is-error h4, .error-text { color: var(--destructive, #c62828); }
.mono { font-family: monospace; }
.link-button { border: 0 !important; background: transparent !important; padding: 0 !important; color: var(--primary); text-decoration: underline; }
.is-active { background: color-mix(in srgb, var(--primary) 18%, var(--background)) !important; }
label { display: flex; align-items: center; gap: 8px; }
input[type="number"] { width: 80px; }
button:not(.icon-button) { border: 1px solid var(--border); border-radius: 4px; background: var(--background); color: var(--foreground); padding: 5px 8px; font: inherit; }
button:not(:disabled):hover { background: color-mix(in srgb, var(--primary) 12%, var(--background)); }
button:disabled { cursor: not-allowed; opacity: .45; }
input, select, textarea { border: 1px solid var(--border); border-radius: 4px; background: var(--background); color: var(--foreground); padding: 5px 8px; font: inherit; }
button:focus-visible, input:focus-visible, select:focus-visible, textarea:focus-visible { outline: 2px solid var(--primary); outline-offset: 2px; }
</style>
