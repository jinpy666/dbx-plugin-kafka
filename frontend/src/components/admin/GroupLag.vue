<script setup lang="ts">
// 消费延迟总览：全部消费组的 lag / 成员 / topic；按 topic 删除组的已提交
// offset（kafbat deleteConsumerGroupOffsets）。
import { computed, onMounted, ref } from "vue";
import { RefreshCw, Trash2 } from "@lucide/vue";
import { adminApi, type GroupLagSummary } from "../../lib/api";
import { toCsv } from "../../lib/adminFormat";
import { saveTextFile } from "../../lib/download";
import { t } from "../../lib/i18n";

const props = defineProps<{ canDelete: boolean }>();
const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
}>();

const groups = ref<GroupLagSummary[]>([]);
const loading = ref(false);
const filter = ref("");
const target = ref<{ group: string; topic: string } | null>(null);
const confirmText = ref("");
const busy = ref(false);

const filtered = computed(() => {
  const needle = filter.value.trim().toLowerCase();
  const rows = needle ? groups.value.filter((row) => row.group.toLowerCase().includes(needle) || row.topics.some((topic) => topic.toLowerCase().includes(needle))) : groups.value;
  return [...rows].sort((a, b) => b.lag - a.lag || a.group.localeCompare(b.group));
});

function message(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

async function load() {
  loading.value = true;
  try {
    groups.value = (await adminApi.groupsLag()).groups ?? [];
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    loading.value = false;
  }
}

function askDelete(group: string, topic: string) {
  target.value = { group, topic };
  confirmText.value = "";
}

async function submitDelete() {
  if (!target.value) return;
  busy.value = true;
  try {
    const result = await adminApi.groupOffsetsDelete(target.value.group, target.value.topic, confirmText.value.trim());
    const failed = (result.rows ?? []).filter((row) => !row.ok);
    if (failed.length) emit("error", failed.map((row) => `${row.partition}: ${row.error}`).join("; "));
    else emit("notify", t("admin.lag.deleted", { count: result.rows?.length ?? 0 }));
    target.value = null;
    await load();
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

async function exportCsv() {
  const csv = toCsv(filtered.value, [
    { key: "group", label: t("admin.topic.group") },
    { key: "state", label: t("admin.topic.state") },
    { key: "members", label: t("admin.topic.members") },
    { key: "lag", label: t("admin.topic.lag") },
    { key: "coordinator", label: t("admin.lag.coordinator") },
    { key: "topics", label: t("admin.lag.topics") },
  ]);
  const outcome = await saveTextFile("consumer-groups.csv", "text/csv", csv);
  if (outcome.mode !== "canceled") emit("notify", t("admin.common.exported"));
}

onMounted(load);
</script>

<template>
  <div class="admin-section">
    <div class="result-meta">
      <span>{{ t("admin.sections.lag") }} · {{ filtered.length }} · {{ t("admin.lag.total") }} {{ filtered.reduce((sum, row) => sum + row.lag, 0) }}</span>
      <span class="inline-actions">
        <input v-model="filter" class="preset-input" type="text" :placeholder="t('admin.common.filter')" spellcheck="false" />
        <button class="qb-add" type="button" :disabled="!filtered.length" @click="exportCsv">{{ t("admin.common.exportCsv") }}</button>
        <button class="icon-button" :title="t('refresh')" @click="load"><RefreshCw :class="{ spinning: loading }" /></button>
      </span>
    </div>
    <p v-if="!filtered.length && !loading" class="empty compact">{{ t("admin.common.empty") }}</p>
    <div v-else class="admin-scroll">
      <table class="admin-table">
        <thead>
          <tr>
            <th>{{ t("admin.topic.group") }}</th><th>{{ t("admin.topic.state") }}</th><th class="num">{{ t("admin.topic.members") }}</th>
            <th class="num">{{ t("admin.topic.lag") }}</th><th class="num">{{ t("admin.lag.coordinator") }}</th><th>{{ t("admin.lag.topics") }}</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="row in filtered" :key="row.group">
            <td class="mono">{{ row.group }}<p v-if="row.error" class="form-error">{{ row.error }}</p></td>
            <td>{{ row.state || "—" }}</td>
            <td class="num">{{ row.members }}</td>
            <td class="num">{{ row.lag }}</td>
            <td class="num">{{ row.coordinator }}</td>
            <td>
              <span v-for="topic in row.topics" :key="topic" class="admin-row-actions" style="margin-right: 8px">
                <span class="mono">{{ topic }}</span>
                <button
                  v-if="props.canDelete"
                  class="icon-button"
                  type="button"
                  :title="t('admin.lag.deleteOffsets')"
                  @click="askDelete(row.group, topic)"
                ><Trash2 aria-hidden="true" /></button>
              </span>
            </td>
          </tr>
        </tbody>
      </table>
    </div>

    <teleport to="body">
      <div v-if="target" class="modal-backdrop" @click.self="target = null">
        <div class="modal small-modal" role="dialog" aria-modal="true">
          <header>
            <h2>{{ t("admin.lag.deleteOffsets") }}</h2>
            <button class="icon-button" :title="t('close')" @click="target = null">✕</button>
          </header>
          <p class="admin-hint">{{ t("admin.lag.deleteOffsetsHint") }}</p>
          <p class="mono">{{ target.group }} → {{ target.topic }}</p>
          <label class="settings-field">
            <span>{{ t("admin.lag.deleteConfirm") }}</span>
            <input v-model="confirmText" type="text" class="mono" spellcheck="false" @keyup.enter="submitDelete" />
          </label>
          <footer>
            <button type="button" @click="target = null">{{ t("cancel") }}</button>
            <button class="danger-button" type="button" :disabled="busy || confirmText.trim() !== target.group" @click="submitDelete">{{ t("delete") }}</button>
          </footer>
        </div>
      </div>
    </teleport>
  </div>
</template>
