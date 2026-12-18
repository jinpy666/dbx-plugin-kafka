<script setup lang="ts">
// 集群概览：分区健康统计、broker 分布与偏差、broker 动态配置编辑、log dir
// 用量与副本迁移（kafbat Brokers 页同义）。
import { computed, onMounted, ref } from "vue";
import { RefreshCw } from "@lucide/vue";
import { adminApi, kafkaApi, type ClusterStats, type ConfigEntry, type LogDirInfo } from "../../lib/api";
import { formatBytes, toCsv } from "../../lib/adminFormat";
import { saveTextFile } from "../../lib/download";
import { t } from "../../lib/i18n";

const props = defineProps<{ canWrite: boolean }>();
const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
}>();

const stats = ref<ClusterStats | null>(null);
const loading = ref(false);
const logDirs = ref<LogDirInfo[]>([]);
const logDirsLoading = ref(false);

const configBroker = ref<number | null>(null);
const configEntries = ref<ConfigEntry[]>([]);
const configFilter = ref("");
const configLoading = ref(false);
const editing = ref<string | null>(null);
const editValue = ref("");
const defaultName = ref("");
const defaultValue = ref("");
const busy = ref(false);

const moveTarget = ref<Record<string, string>>({});

function message(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

async function load() {
  loading.value = true;
  try {
    stats.value = await adminApi.clusterStats();
    if (configBroker.value === null && stats.value.brokers.length) {
      configBroker.value = stats.value.brokers[0].nodeId;
      void loadConfig();
    }
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    loading.value = false;
  }
}

async function loadLogDirs() {
  logDirsLoading.value = true;
  try {
    logDirs.value = (await adminApi.logDirs()).logDirs ?? [];
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    logDirsLoading.value = false;
  }
}

async function loadConfig() {
  if (configBroker.value === null) return;
  configLoading.value = true;
  editing.value = null;
  try {
    configEntries.value = (await kafkaApi.brokersConfig(configBroker.value)).entries ?? [];
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    configLoading.value = false;
  }
}

const filteredConfig = computed(() => {
  const needle = configFilter.value.trim().toLowerCase();
  return needle ? configEntries.value.filter((entry) => entry.name.toLowerCase().includes(needle)) : configEntries.value;
});

function startEdit(entry: ConfigEntry) {
  editing.value = entry.name;
  editValue.value = entry.sensitive ? "" : entry.value ?? "";
}

async function saveConfig(brokerId: number | undefined, name: string, value: string | null) {
  busy.value = true;
  try {
    await adminApi.brokerConfigAlter(brokerId, name, value);
    emit("notify", t("admin.cluster.configSaved"));
    editing.value = null;
    if (brokerId !== undefined) await loadConfig();
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

function dirsOf(broker: number) {
  return logDirs.value.filter((dir) => dir.broker === broker && !dir.error).map((dir) => dir.dir);
}

async function move(broker: number, topic: string, partition: number, from: string) {
  const key = `${broker}/${topic}/${partition}`;
  const target = moveTarget.value[key];
  if (!target || target === from) return;
  busy.value = true;
  try {
    await adminApi.logDirMove(broker, topic, partition, target);
    emit("notify", t("admin.cluster.moved"));
    await loadLogDirs();
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

async function exportBrokers() {
  if (!stats.value) return;
  const csv = toCsv(stats.value.brokers, [
    { key: "nodeId", label: t("admin.cluster.node") },
    { key: "host", label: t("admin.cluster.host") },
    { key: "port", label: "Port" },
    { key: "rack", label: t("admin.cluster.rack") },
    { key: "leaders", label: t("admin.cluster.leaders") },
    { key: "replicas", label: t("admin.cluster.replicas") },
    { key: "outOfSync", label: t("admin.cluster.outOfSync") },
    { key: "leaderSkew", label: t("admin.cluster.leaderSkew") },
    { key: "replicaSkew", label: t("admin.cluster.replicaSkew") },
  ]);
  const outcome = await saveTextFile("brokers.csv", "text/csv", csv);
  if (outcome.mode !== "canceled") emit("notify", t("admin.common.exported"));
}

onMounted(() => {
  void load();
  void loadLogDirs();
});
</script>

<template>
  <div class="admin-section">
    <div class="result-meta">
      <span>{{ t("admin.sections.cluster") }}<template v-if="stats?.clusterId"> · <span class="mono">{{ stats.clusterId }}</span></template></span>
      <span class="inline-actions">
        <button class="qb-add" type="button" :disabled="!stats" @click="exportBrokers">{{ t("admin.common.exportCsv") }}</button>
        <button class="icon-button" :title="t('refresh')" @click="load(); loadLogDirs()"><RefreshCw :class="{ spinning: loading }" /></button>
      </span>
    </div>

    <div v-if="stats" class="admin-stats">
      <div class="admin-stat"><span>{{ t("admin.cluster.controller") }}</span><strong>{{ stats.controller }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.brokers") }}</span><strong>{{ stats.brokerCount }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.topics") }}</span><strong>{{ stats.topicCount }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.internalTopics") }}</span><strong>{{ stats.internalTopicCount }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.partitions") }}</span><strong>{{ stats.partitionCount }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.online") }}</span><strong>{{ stats.onlinePartitionCount }}</strong></div>
      <div class="admin-stat" :class="{ 'is-bad': stats.offlinePartitionCount > 0 }"><span>{{ t("admin.cluster.offline") }}</span><strong>{{ stats.offlinePartitionCount }}</strong></div>
      <div class="admin-stat" :class="{ 'is-warn': stats.underReplicatedPartitions > 0 }"><span>{{ t("admin.cluster.underReplicated") }}</span><strong>{{ stats.underReplicatedPartitions }}</strong></div>
      <div class="admin-stat"><span>{{ t("admin.cluster.inSync") }}</span><strong>{{ stats.inSyncReplicaCount }} / {{ stats.replicaCount }}</strong></div>
      <div class="admin-stat" :class="{ 'is-warn': stats.outOfSyncReplicaCount > 0 }"><span>{{ t("admin.cluster.outOfSync") }}</span><strong>{{ stats.outOfSyncReplicaCount }}</strong></div>
    </div>
    <p v-else-if="loading" class="empty compact">{{ t("admin.common.loading") }}</p>

    <div v-if="stats" class="admin-scroll">
      <table class="admin-table">
        <thead>
          <tr>
            <th>{{ t("admin.cluster.node") }}</th><th>{{ t("admin.cluster.host") }}</th><th>{{ t("admin.cluster.rack") }}</th>
            <th class="num">{{ t("admin.cluster.leaders") }}</th><th class="num">{{ t("admin.cluster.leaderSkew") }}</th>
            <th class="num">{{ t("admin.cluster.replicas") }}</th><th class="num">{{ t("admin.cluster.replicaSkew") }}</th>
            <th class="num">{{ t("admin.cluster.outOfSync") }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="broker in stats.brokers" :key="broker.nodeId">
            <td class="mono">{{ broker.nodeId }} <span v-if="broker.controller" class="badge">{{ t("admin.cluster.controller") }}</span></td>
            <td class="mono">{{ broker.host }}:{{ broker.port }}</td>
            <td>{{ broker.rack || "—" }}</td>
            <td class="num">{{ broker.leaders }}</td>
            <td class="num">{{ broker.leaderSkew }}%</td>
            <td class="num">{{ broker.replicas }}</td>
            <td class="num">{{ broker.replicaSkew }}%</td>
            <td class="num">{{ broker.outOfSync }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <p class="subpanel-title">{{ t("admin.cluster.configTitle") }}</p>
    <div class="kafka-form kafka-form--bare">
      <label class="field">
        <span>{{ t("admin.cluster.broker") }}</span>
        <select v-model.number="configBroker" @change="loadConfig">
          <option v-for="broker in stats?.brokers ?? []" :key="broker.nodeId" :value="broker.nodeId">{{ broker.nodeId }} · {{ broker.host }}</option>
        </select>
      </label>
      <label class="field">
        <span>{{ t("admin.common.filter") }}</span>
        <input v-model="configFilter" type="text" spellcheck="false" />
      </label>
    </div>
    <div class="admin-scroll">
      <table class="admin-table">
        <thead>
          <tr><th>{{ t("admin.cluster.configName") }}</th><th>{{ t("admin.cluster.configValue") }}</th><th>{{ t("admin.cluster.configSource") }}</th><th /></tr>
        </thead>
        <tbody>
          <tr v-if="configLoading"><td colspan="4" class="muted">{{ t("admin.common.loading") }}</td></tr>
          <tr v-for="entry in filteredConfig" :key="entry.name">
            <td class="mono">{{ entry.name }}</td>
            <td class="mono">
              <input v-if="editing === entry.name" v-model="editValue" type="text" spellcheck="false" @keyup.enter="saveConfig(configBroker ?? undefined, entry.name, editValue)" />
              <template v-else>{{ entry.sensitive ? "******" : entry.value }}</template>
            </td>
            <td>{{ entry.source || "—" }}</td>
            <td>
              <span v-if="props.canWrite" class="admin-row-actions">
                <template v-if="editing === entry.name">
                  <button class="qb-add" type="button" :disabled="busy" @click="saveConfig(configBroker ?? undefined, entry.name, editValue)">{{ t("save") }}</button>
                  <button class="qb-add" type="button" @click="editing = null">{{ t("cancel") }}</button>
                </template>
                <template v-else>
                  <button class="qb-add" type="button" @click="startEdit(entry)">{{ t("admin.cluster.edit") }}</button>
                  <button v-if="entry.source && entry.source.startsWith('DYNAMIC')" class="qb-add" type="button" :disabled="busy" @click="saveConfig(configBroker ?? undefined, entry.name, null)">{{ t("admin.cluster.reset") }}</button>
                </template>
              </span>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
    <div v-if="props.canWrite" class="kafka-form kafka-form--bare">
      <label class="field">
        <span>{{ t("admin.cluster.clusterDefault") }} · {{ t("admin.cluster.configName") }}</span>
        <input v-model="defaultName" type="text" spellcheck="false" placeholder="log.retention.ms" />
      </label>
      <label class="field">
        <span>{{ t("admin.cluster.configValue") }}</span>
        <input v-model="defaultValue" type="text" spellcheck="false" />
      </label>
      <button class="primary-button compact" type="button" :disabled="busy || !defaultName.trim()" @click="saveConfig(undefined, defaultName.trim(), defaultValue)">{{ t("save") }}</button>
      <button class="qb-add" type="button" :disabled="busy || !defaultName.trim()" @click="saveConfig(undefined, defaultName.trim(), null)">{{ t("admin.cluster.reset") }}</button>
    </div>

    <p class="subpanel-title">
      {{ t("admin.cluster.logDirs") }}
      <button class="icon-button" :title="t('refresh')" @click="loadLogDirs"><RefreshCw :class="{ spinning: logDirsLoading }" /></button>
    </p>
    <p v-if="!logDirs.length && !logDirsLoading" class="empty compact">{{ t("admin.common.empty") }}</p>
    <details v-for="dir in logDirs" :key="dir.broker + dir.dir" class="admin-logdir">
      <summary>
        <span class="mono">{{ dir.broker }} · {{ dir.dir }}</span>
        <span v-if="dir.error" class="badge badge-warn">{{ dir.error }}</span>
        <span class="muted"> · {{ t("admin.cluster.size") }} {{ formatBytes(dir.size) }}</span>
        <span v-if="dir.totalBytes > 0" class="muted"> · {{ t("admin.cluster.usable") }} {{ formatBytes(dir.usableBytes) }} / {{ formatBytes(dir.totalBytes) }}</span>
      </summary>
      <div class="admin-scroll">
        <table class="admin-table">
          <thead>
            <tr><th>{{ t("admin.common.topic") }}</th><th class="num">{{ t("admin.common.partition") }}</th><th class="num">{{ t("admin.cluster.size") }}</th><th class="num">{{ t("admin.cluster.offsetLag") }}</th><th v-if="props.canWrite && dirsOf(dir.broker).length > 1">{{ t("admin.cluster.moveTo") }}</th></tr>
          </thead>
          <tbody>
            <template v-for="topic in dir.topics" :key="topic.topic">
              <tr v-for="partition in topic.partitions" :key="topic.topic + partition.partition">
                <td class="mono">{{ topic.topic }} <span v-if="partition.isFuture" class="badge">{{ t("admin.cluster.future") }}</span></td>
                <td class="num">{{ partition.partition }}</td>
                <td class="num">{{ formatBytes(partition.size) }}</td>
                <td class="num">{{ partition.offsetLag }}</td>
                <td v-if="props.canWrite && dirsOf(dir.broker).length > 1">
                  <span class="admin-row-actions">
                    <select v-model="moveTarget[`${dir.broker}/${topic.topic}/${partition.partition}`]">
                      <option v-for="target in dirsOf(dir.broker).filter((d) => d !== dir.dir)" :key="target" :value="target">{{ target }}</option>
                    </select>
                    <button class="qb-add" type="button" :disabled="busy" @click="move(dir.broker, topic.topic, partition.partition, dir.dir)">{{ t("admin.cluster.move") }}</button>
                  </span>
                </td>
              </tr>
            </template>
          </tbody>
        </table>
      </div>
    </details>
  </div>
</template>

<style scoped>
.admin-logdir summary { cursor: pointer; font-size: 11px; padding: 4px 0; }
</style>
