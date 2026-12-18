<script setup lang="ts">
// Client quotas：列表 + 新增/编辑（kafbat upsertClientQuotas：提交的 key 即
// 该实体的全部 quota，未提交的现有 key 会被移除）。
import { onMounted, ref } from "vue";
import { Plus, RefreshCw } from "@lucide/vue";
import { adminApi, type ClientQuota, type QuotaEntity } from "../../lib/api";
import { t } from "../../lib/i18n";

const props = defineProps<{ canWrite: boolean }>();
const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
}>();

/** Kafka 内置 quota key（用户也可以手填其他 key）。 */
const KNOWN_KEYS = ["producer_byte_rate", "consumer_byte_rate", "request_percentage", "controller_mutation_rate", "connection_creation_rate"];

const quotas = ref<ClientQuota[]>([]);
const loading = ref(false);
const busy = ref(false);
const editorOpen = ref(false);
const entity = ref({ user: "", clientId: "", ip: "" });
const entityLocked = ref(false);
const rows = ref<Array<{ key: string; value: string | number }>>([]);

function message(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

async function load() {
  loading.value = true;
  try {
    quotas.value = (await adminApi.quotasList()).quotas ?? [];
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    loading.value = false;
  }
}

function openNew() {
  entity.value = { user: "", clientId: "", ip: "" };
  entityLocked.value = false;
  rows.value = [{ key: "producer_byte_rate", value: "" }];
  editorOpen.value = true;
}

function openEdit(quota: ClientQuota) {
  entity.value = { user: quota.user ?? "", clientId: quota.clientId ?? "", ip: quota.ip ?? "" };
  entityLocked.value = true;
  rows.value = Object.entries(quota.quotas).map(([key, value]) => ({ key, value: String(value) }));
  editorOpen.value = true;
}

function sameEntity(a: QuotaEntity, b: QuotaEntity) {
  return (a.user ?? "") === (b.user ?? "") && (a.clientId ?? "") === (b.clientId ?? "") && (a.ip ?? "") === (b.ip ?? "");
}

function applyLocal(target: QuotaEntity, values: Record<string, number>) {
  const rest = quotas.value.filter((quota) => !sameEntity(quota, target));
  quotas.value = Object.keys(values).length ? [...rest, { ...target, quotas: values }] : rest;
}

function entityPayload(): QuotaEntity | null {
  const out: QuotaEntity = {};
  if (entity.value.user.trim()) out.user = entity.value.user.trim();
  if (entity.value.clientId.trim()) out.clientId = entity.value.clientId.trim();
  if (entity.value.ip.trim()) out.ip = entity.value.ip.trim();
  return Object.keys(out).length ? out : null;
}

async function save(removeAll = false) {
  const target = entityPayload();
  if (!target) {
    emit("error", t("admin.quota.entityRequired"));
    return;
  }
  const values: Record<string, number> = {};
  if (!removeAll) {
    for (const row of rows.value) {
      // type=number 的 v-model 会把输入转成 number，空值仍是 ""：统一按字符串判空。
      const key = row.key.trim();
      const raw = String(row.value ?? "").trim();
      const value = Number(raw);
      if (key && raw !== "" && Number.isFinite(value)) values[key] = value;
    }
  }
  busy.value = true;
  try {
    await adminApi.quotaUpsert(target, values);
    emit("notify", t("admin.quota.saved"));
    editorOpen.value = false;
    // KRaft 元数据异步传播：立即 DescribeClientQuotas 常读到旧值，
    // 所以本地先应用写入结果，用户可随时点刷新拿到 broker 视图。
    applyLocal(target, values);
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

onMounted(load);
</script>

<template>
  <div class="admin-section">
    <div class="result-meta">
      <span>{{ t("admin.sections.quotas") }} · {{ quotas.length }}</span>
      <span class="inline-actions">
        <button class="qb-add" type="button" :disabled="!props.canWrite" :title="props.canWrite ? undefined : t('readOnly')" @click="openNew"><Plus aria-hidden="true" /> {{ t("admin.quota.add") }}</button>
        <button class="icon-button" :title="t('refresh')" @click="load"><RefreshCw :class="{ spinning: loading }" /></button>
      </span>
    </div>
    <p v-if="!quotas.length && !loading" class="empty compact">{{ t("admin.quota.empty") }}</p>
    <div v-else class="admin-scroll">
      <table class="admin-table">
        <thead><tr><th>{{ t("admin.quota.user") }}</th><th>{{ t("admin.quota.clientId") }}</th><th>{{ t("admin.quota.ip") }}</th><th>{{ t("admin.quota.quotas") }}</th><th /></tr></thead>
        <tbody>
          <tr v-for="quota in quotas" :key="`${quota.user}|${quota.clientId}|${quota.ip}`">
            <td class="mono">{{ quota.user ?? "—" }}</td>
            <td class="mono">{{ quota.clientId ?? "—" }}</td>
            <td class="mono">{{ quota.ip ?? "—" }}</td>
            <td class="mono">
              <div v-for="(value, key) in quota.quotas" :key="key">{{ key }} = {{ value }}</div>
            </td>
            <td><button v-if="props.canWrite" class="qb-add" type="button" @click="openEdit(quota)">{{ t("admin.quota.edit") }}</button></td>
          </tr>
        </tbody>
      </table>
    </div>

    <teleport to="body">
      <div v-if="editorOpen" class="modal-backdrop" @click.self="editorOpen = false">
        <div class="modal" role="dialog" aria-modal="true">
          <header>
            <h2>{{ t("admin.quota.title") }}</h2>
            <button class="icon-button" :title="t('close')" @click="editorOpen = false">✕</button>
          </header>
          <div class="settings-body">
            <label class="settings-field"><span>{{ t("admin.quota.user") }}</span><input v-model="entity.user" type="text" :disabled="entityLocked" spellcheck="false" /></label>
            <label class="settings-field"><span>{{ t("admin.quota.clientId") }}</span><input v-model="entity.clientId" type="text" :disabled="entityLocked" spellcheck="false" /></label>
            <label class="settings-field"><span>{{ t("admin.quota.ip") }}</span><input v-model="entity.ip" type="text" :disabled="entityLocked" spellcheck="false" /></label>
            <div v-for="(row, index) in rows" :key="index" class="attr-row">
              <input v-model="row.key" type="text" list="admin-quota-keys" :placeholder="t('admin.quota.key')" spellcheck="false" />
              <input v-model="row.value" type="number" min="0" :placeholder="t('admin.quota.value')" />
              <button class="row-remove" type="button" @click="rows.splice(index, 1)">✕</button>
            </div>
            <datalist id="admin-quota-keys"><option v-for="key in KNOWN_KEYS" :key="key" :value="key" /></datalist>
            <button class="qb-add" style="align-self: flex-start" type="button" @click="rows.push({ key: '', value: '' })">+ {{ t("admin.quota.addKey") }}</button>
          </div>
          <footer>
            <button v-if="entityLocked" class="danger-button" type="button" :disabled="busy" @click="save(true)">{{ t("admin.quota.removeAll") }}</button>
            <button type="button" @click="editorOpen = false">{{ t("cancel") }}</button>
            <button class="primary-button" type="button" :disabled="busy" @click="save()">{{ t("save") }}</button>
          </footer>
        </div>
      </div>
    </teleport>
  </div>
</template>
