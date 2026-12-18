<script setup lang="ts">
// Topic 工具：克隆 / 重建 / 副本因子 / 活跃 producer / 消费组 / 全量分析
// （kafbat Topic 详情页同义）。
import { computed, onBeforeUnmount, ref, watch } from "vue";
import { RefreshCw } from "@lucide/vue";
import { adminApi, type ActiveProducer, type AnalysisStats, type AnalysisStatus, type GroupLagSummary, type KafkaTopic, type ReplicaAssignment } from "../../lib/api";
import { formatTimestamp } from "../../lib/adminFormat";
import { t } from "../../lib/i18n";

type Tool = "clone" | "recreate" | "replication" | "producers" | "consumers" | "analysis";

const props = defineProps<{
  topics: KafkaTopic[];
  canWrite: boolean;
  canDelete: boolean;
  requestedTopic?: string;
}>();
const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
  (e: "topics-changed"): void;
}>();

const TOOLS: Tool[] = ["clone", "recreate", "replication", "producers", "consumers", "analysis"];
const tool = ref<Tool>("clone");
const topic = ref("");
const busy = ref(false);

const topicNames = computed(() => props.topics.map((item) => item.name).sort((a, b) => a.localeCompare(b)));
const current = computed(() => props.topics.find((item) => item.name === topic.value));

watch(
  () => props.requestedTopic,
  (next) => {
    if (next) topic.value = next;
  },
  { immediate: true },
);

function message(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

async function run(action: () => Promise<void>) {
  busy.value = true;
  try {
    await action();
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

// --- clone ---
const cloneName = ref("");
const clonePartitions = ref("");
const cloneRF = ref("");
function submitClone() {
  return run(async () => {
    const result = await adminApi.topicClone(topic.value, cloneName.value.trim(), Number(clonePartitions.value) || undefined, Number(cloneRF.value) || undefined);
    emit("notify", t("admin.topic.cloned", { topic: result.topic }));
    cloneName.value = "";
    emit("topics-changed");
  });
}

// --- recreate ---
const recreateConfirm = ref("");
function submitRecreate() {
  return run(async () => {
    const result = await adminApi.topicRecreate(topic.value, recreateConfirm.value.trim());
    emit("notify", t("admin.topic.recreated", { topic: result.topic }));
    recreateConfirm.value = "";
    emit("topics-changed");
  });
}

// --- replication ---
const rfTarget = ref("");
const assignments = ref<ReplicaAssignment[]>([]);
function submitReplication() {
  return run(async () => {
    const result = await adminApi.topicReplicationUpdate(topic.value, Number(rfTarget.value));
    assignments.value = result.assignments ?? [];
    emit("notify", t("admin.topic.rfApplied", { count: assignments.value.length }));
    emit("topics-changed");
  });
}

// --- producers / consumers ---
const producers = ref<ActiveProducer[]>([]);
const producerErrors = ref<Array<{ partition: number; error: string }>>([]);
const groups = ref<GroupLagSummary[]>([]);
function loadProducers() {
  return run(async () => {
    const result = await adminApi.topicProducers(topic.value);
    producers.value = result.producers ?? [];
    producerErrors.value = result.errors ?? [];
  });
}
function loadGroups() {
  return run(async () => {
    groups.value = (await adminApi.topicGroups(topic.value)).groups ?? [];
  });
}

// --- analysis ---
const analysis = ref<AnalysisStatus | null>(null);
let pollTimer: number | undefined;
function stopPolling() {
  if (pollTimer !== undefined) window.clearTimeout(pollTimer);
  pollTimer = undefined;
}
function schedulePoll(name: string) {
  stopPolling();
  pollTimer = window.setTimeout(async () => {
    try {
      const status = await adminApi.analysisStatus(name);
      if (topic.value !== name) return;
      analysis.value = status;
      if (status.state === "running") schedulePoll(name);
    } catch (cause) {
      emit("error", message(cause));
    }
  }, 1000);
}
async function refreshAnalysis() {
  stopPolling();
  if (!topic.value) return;
  const name = topic.value;
  try {
    const status = await adminApi.analysisStatus(name);
    if (topic.value !== name) return;
    analysis.value = status;
    if (status.state === "running") schedulePoll(name);
  } catch (cause) {
    emit("error", message(cause));
  }
}
function startAnalysis() {
  return run(async () => {
    const name = topic.value;
    analysis.value = await adminApi.analysisStart(name);
    if (analysis.value.state === "running") schedulePoll(name);
  });
}
function cancelAnalysis() {
  return run(async () => {
    stopPolling();
    analysis.value = await adminApi.analysisCancel(topic.value);
  });
}
const hourlyMax = computed(() => Math.max(1, ...(analysis.value?.result?.total.hourlyCounts ?? []).map((bucket) => bucket.count)));
const analysisStateLabel = computed(() => {
  const state = analysis.value?.state;
  if (state === "running") return t("admin.topic.stateRunning");
  if (state === "completed") return t("admin.topic.stateCompleted");
  if (state === "canceled") return t("admin.topic.stateCanceled");
  if (state === "failed") return t("admin.topic.stateFailed");
  return "";
});
function statRows(stats: AnalysisStats) {
  return [
    { label: t("admin.topic.messages"), value: stats.totalMessages },
    { label: t("admin.topic.nullKeys"), value: stats.nullKeys },
    { label: t("admin.topic.nullValues"), value: stats.nullValues },
    { label: t("admin.topic.uniqKeys"), value: stats.approxUniqKeys },
    { label: t("admin.topic.uniqValues"), value: stats.approxUniqValues },
    { label: t("admin.topic.offsets"), value: stats.minOffset === undefined ? "—" : `${stats.minOffset} – ${stats.maxOffset}` },
    { label: t("admin.topic.timeRange"), value: `${formatTimestamp(stats.minTimestamp)} – ${formatTimestamp(stats.maxTimestamp)}` },
  ];
}

watch([topic, tool], ([name, next]) => {
  producers.value = [];
  producerErrors.value = [];
  groups.value = [];
  assignments.value = [];
  if (!name) return;
  if (next === "producers") void loadProducers();
  if (next === "consumers") void loadGroups();
  if (next === "analysis") void refreshAnalysis();
  else stopPolling();
});

onBeforeUnmount(stopPolling);
</script>

<template>
  <div class="admin-section">
    <div class="kafka-form kafka-form--bare">
      <label class="field">
        <span>{{ t("admin.common.topic") }}</span>
        <select v-model="topic">
          <option value="" disabled>—</option>
          <option v-for="name in topicNames" :key="name" :value="name">{{ name }}</option>
        </select>
      </label>
      <span v-if="current" class="muted" style="font-size: 11px">{{ current.partitionCount }}p · RF {{ current.replicationFactor }}</span>
    </div>
    <div class="admin-subtabs">
      <button v-for="key in TOOLS" :key="key" type="button" :class="{ 'is-active': tool === key }" @click="tool = key">{{ t(`admin.topic.${key}`) }}</button>
    </div>

    <p v-if="!topic" class="empty compact">{{ t("admin.common.topic") }} —</p>

    <template v-else-if="tool === 'clone'">
      <p class="admin-hint">{{ t("admin.topic.cloneHint") }}</p>
      <div class="kafka-form kafka-form--bare">
        <label class="field"><span>{{ t("admin.topic.newTopic") }}</span><input v-model="cloneName" type="text" spellcheck="false" /></label>
        <label class="field"><span>{{ t("admin.topic.partitionsOptional") }}</span><input v-model="clonePartitions" type="number" min="1" /></label>
        <label class="field"><span>{{ t("admin.topic.rfOptional") }}</span><input v-model="cloneRF" type="number" min="1" /></label>
        <button class="primary-button compact" type="button" :disabled="!canWrite || busy || !cloneName.trim()" :title="canWrite ? undefined : t('readOnly')" @click="submitClone">{{ t("admin.topic.clone") }}</button>
      </div>
    </template>

    <template v-else-if="tool === 'recreate'">
      <p class="admin-hint">{{ t("admin.topic.recreateHint") }}</p>
      <p v-if="!canDelete || !canWrite" class="form-error">{{ canWrite ? t("admin.common.deleteBlockedHint") : t("admin.common.readOnlyHint") }}</p>
      <div class="kafka-form kafka-form--bare">
        <label class="field"><span>{{ t("admin.topic.confirmLabel", { topic }) }}</span><input v-model="recreateConfirm" type="text" class="mono" spellcheck="false" /></label>
        <button class="danger-button" type="button" :disabled="!canWrite || !canDelete || busy || recreateConfirm.trim() !== topic" @click="submitRecreate">{{ t("admin.topic.recreate") }}</button>
      </div>
    </template>

    <template v-else-if="tool === 'replication'">
      <p class="admin-hint">{{ t("admin.topic.rfHint") }}</p>
      <div class="kafka-form kafka-form--bare">
        <label class="field"><span>{{ t("admin.topic.rfTarget") }}</span><input v-model="rfTarget" type="number" min="1" /></label>
        <button class="primary-button compact" type="button" :disabled="!canWrite || busy || !(Number(rfTarget) > 0)" :title="canWrite ? undefined : t('readOnly')" @click="submitReplication">{{ t("confirm") }}</button>
      </div>
      <div v-if="assignments.length" class="admin-scroll">
        <table class="admin-table">
          <thead><tr><th class="num">{{ t("admin.common.partition") }}</th><th>{{ t("admin.topic.assignment") }}</th><th>{{ t("admin.common.error") }}</th></tr></thead>
          <tbody>
            <tr v-for="row in assignments" :key="row.partition"><td class="num">{{ row.partition }}</td><td class="mono">{{ row.replicas.join(", ") }}</td><td class="form-error">{{ row.error }}</td></tr>
          </tbody>
        </table>
      </div>
    </template>

    <template v-else-if="tool === 'producers'">
      <div class="result-meta">
        <span>{{ t("admin.topic.producers") }} · {{ producers.length }}</span>
        <button class="icon-button" :title="t('refresh')" @click="loadProducers"><RefreshCw :class="{ spinning: busy }" /></button>
      </div>
      <p v-if="!producers.length && !busy" class="empty compact">{{ t("admin.topic.noProducers") }}</p>
      <div v-else class="admin-scroll">
        <table class="admin-table">
          <thead>
            <tr>
              <th class="num">{{ t("admin.common.partition") }}</th><th class="num">{{ t("admin.topic.leader") }}</th><th class="num">{{ t("admin.topic.producerId") }}</th>
              <th class="num">{{ t("admin.topic.epoch") }}</th><th class="num">{{ t("admin.topic.lastSequence") }}</th><th>{{ t("admin.topic.lastTimestamp") }}</th>
              <th class="num">{{ t("admin.topic.txnStart") }}</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in producers" :key="`${row.partition}-${row.producerId}`">
              <td class="num">{{ row.partition }}</td><td class="num">{{ row.leader }}</td><td class="num mono">{{ row.producerId }}</td>
              <td class="num">{{ row.producerEpoch }}</td><td class="num">{{ row.lastSequence }}</td><td>{{ formatTimestamp(row.lastTimestamp) }}</td>
              <td class="num">{{ row.currentTxnStartOffset >= 0 ? row.currentTxnStartOffset : "—" }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <p v-for="row in producerErrors" :key="row.partition" class="form-error">{{ t("admin.common.partition") }} {{ row.partition }}: {{ row.error }}</p>
    </template>

    <template v-else-if="tool === 'consumers'">
      <div class="result-meta">
        <span>{{ t("admin.topic.consumers") }} · {{ groups.length }}</span>
        <button class="icon-button" :title="t('refresh')" @click="loadGroups"><RefreshCw :class="{ spinning: busy }" /></button>
      </div>
      <p v-if="!groups.length && !busy" class="empty compact">{{ t("admin.topic.noGroups") }}</p>
      <div v-else class="admin-scroll">
        <table class="admin-table">
          <thead><tr><th>{{ t("admin.topic.group") }}</th><th>{{ t("admin.topic.state") }}</th><th class="num">{{ t("admin.topic.members") }}</th><th class="num">{{ t("admin.topic.lag") }}</th></tr></thead>
          <tbody>
            <tr v-for="row in groups" :key="row.group">
              <td class="mono">{{ row.group }}</td><td>{{ row.state || "—" }}</td><td class="num">{{ row.members }}</td><td class="num">{{ row.lag }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </template>

    <template v-else-if="tool === 'analysis'">
      <p class="admin-hint">{{ t("admin.topic.analysisHint") }}</p>
      <div class="kafka-form kafka-form--bare">
        <button class="primary-button compact" type="button" :disabled="busy || analysis?.state === 'running'" @click="startAnalysis">{{ t("admin.topic.start") }}</button>
        <button v-if="analysis?.state === 'running'" class="qb-add" type="button" :disabled="busy" @click="cancelAnalysis">{{ t("admin.topic.cancel") }}</button>
        <span v-if="analysisStateLabel" class="badge">{{ analysisStateLabel }}</span>
      </div>
      <template v-if="analysis && analysis.state !== 'none'">
        <div class="admin-progress"><div :style="{ width: `${analysis.percent}%` }" /></div>
        <p class="admin-hint">{{ t("admin.topic.progress", { scanned: analysis.scanned, total: analysis.total, percent: analysis.percent }) }}</p>
        <p v-if="analysis.error" class="form-error">{{ analysis.error }}</p>
      </template>
      <template v-if="analysis?.result">
        <div class="admin-stats">
          <div v-for="row in statRows(analysis.result.total)" :key="row.label" class="admin-stat"><span>{{ row.label }}</span><strong>{{ row.value }}</strong></div>
        </div>
        <div class="admin-scroll">
          <table class="admin-table">
            <thead>
              <tr><th /><th class="num">{{ t("admin.topic.sum") }}</th><th class="num">{{ t("admin.topic.min") }}</th><th class="num">{{ t("admin.topic.max") }}</th><th class="num">{{ t("admin.topic.avg") }}</th><th class="num">p50</th><th class="num">p75</th><th class="num">p95</th><th class="num">p99</th><th class="num">p99.9</th></tr>
            </thead>
            <tbody>
              <tr v-for="row in [{ label: t('admin.topic.keySize'), s: analysis.result.total.keySize }, { label: t('admin.topic.valueSize'), s: analysis.result.total.valueSize }]" :key="row.label">
                <td>{{ row.label }}</td><td class="num">{{ row.s.sum }}</td><td class="num">{{ row.s.min }}</td><td class="num">{{ row.s.max }}</td><td class="num">{{ row.s.avg }}</td>
                <td class="num">{{ row.s.p50 }}</td><td class="num">{{ row.s.p75 }}</td><td class="num">{{ row.s.p95 }}</td><td class="num">{{ row.s.p99 }}</td><td class="num">{{ row.s.p999 }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <template v-if="analysis.result.total.hourlyCounts?.length">
          <p class="subpanel-title">{{ t("admin.topic.hourly") }}</p>
          <div class="admin-bars">
            <div v-for="bucket in analysis.result.total.hourlyCounts" :key="bucket.hourStart" :style="{ height: `${(bucket.count / hourlyMax) * 100}%` }" :title="`${formatTimestamp(bucket.hourStart)} · ${bucket.count}`" />
          </div>
        </template>
        <p class="subpanel-title">{{ t("admin.topic.perPartition") }}</p>
        <div class="admin-scroll">
          <table class="admin-table">
            <thead>
              <tr>
                <th class="num">{{ t("admin.common.partition") }}</th><th class="num">{{ t("admin.topic.messages") }}</th><th>{{ t("admin.topic.offsets") }}</th>
                <th class="num">{{ t("admin.topic.nullKeys") }}</th><th class="num">{{ t("admin.topic.uniqKeys") }}</th><th class="num">{{ t("admin.topic.valueSize") }} · {{ t("admin.topic.avg") }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in analysis.result.partitions" :key="row.partition">
                <td class="num">{{ row.partition }}</td><td class="num">{{ row.totalMessages }}</td>
                <td class="mono">{{ row.minOffset === undefined ? "—" : `${row.minOffset} – ${row.maxOffset}` }}</td>
                <td class="num">{{ row.nullKeys }}</td><td class="num">{{ row.approxUniqKeys }}</td><td class="num">{{ row.valueSize.avg }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </template>
    </template>
  </div>
</template>
