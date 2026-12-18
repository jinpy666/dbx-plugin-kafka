<script setup lang="ts">
// ACL 工具：角色模板（consumer / producer / streams，kafbat 同款展开规则）
// 与 kafbat 兼容 CSV 的导出 / 同步（先预览差异，再应用）。
import { computed, ref } from "vue";
import { adminApi, type AclSyncResult, type AclTemplateKind, type KafkaAcl } from "../../lib/api";
import { parseList } from "../../lib/adminFormat";
import { saveTextFile } from "../../lib/download";
import { t } from "../../lib/i18n";

const props = defineProps<{ canWrite: boolean; canDelete: boolean }>();
const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
}>();

const mode = ref<"template" | "csv">("template");
const busy = ref(false);

function message(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

// --- template ---
const kind = ref<AclTemplateKind>("consumer");
const form = ref({
  principal: "User:", host: "*", topics: "", topicsPrefix: "", groups: "", groupsPrefix: "",
  transactionalId: "", transactionalIdPrefix: "", idempotent: false, applicationId: "", inputTopics: "", outputTopics: "",
});
const preview = ref<KafkaAcl[]>([]);
const templateErrors = ref<string[]>([]);

function templateParams() {
  const f = form.value;
  return {
    kind: kind.value, principal: f.principal.trim(), host: f.host.trim() || "*",
    topics: parseList(f.topics), topicsPrefix: f.topicsPrefix.trim(), groups: parseList(f.groups), groupsPrefix: f.groupsPrefix.trim(),
    transactionalId: f.transactionalId.trim(), transactionalIdPrefix: f.transactionalIdPrefix.trim(), idempotent: f.idempotent,
    applicationId: f.applicationId.trim(), inputTopics: parseList(f.inputTopics), outputTopics: parseList(f.outputTopics),
  };
}

async function runTemplate(dryRun: boolean) {
  busy.value = true;
  templateErrors.value = [];
  try {
    const result = await adminApi.aclTemplate(templateParams(), dryRun);
    preview.value = result.acls ?? [];
    templateErrors.value = result.errors ?? [];
    if (!dryRun) emit("notify", t("admin.acl.created", { count: preview.value.length - templateErrors.value.length }));
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

// --- csv ---
const csvText = ref("");
const plan = ref<AclSyncResult | null>(null);
const fileInput = ref<HTMLInputElement | null>(null);

async function exportCsv() {
  busy.value = true;
  try {
    const result = await adminApi.aclCsvExport();
    csvText.value = result.content;
    const outcome = await saveTextFile(result.filename || "acls.csv", "text/csv", result.content);
    if (outcome.mode !== "canceled") emit("notify", t("admin.common.exported"));
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

async function loadFile(event: Event) {
  const file = (event.target as HTMLInputElement).files?.[0];
  if (!file) return;
  csvText.value = await file.text();
  plan.value = null;
  if (fileInput.value) fileInput.value.value = "";
}

async function runSync(dryRun: boolean) {
  busy.value = true;
  try {
    plan.value = await adminApi.aclCsvSync(csvText.value, dryRun);
    if (!dryRun) {
      if (plan.value.errors.length) emit("error", plan.value.errors.join("\n"));
      else emit("notify", t("admin.acl.synced"));
    }
  } catch (cause) {
    emit("error", message(cause));
  } finally {
    busy.value = false;
  }
}

const canApply = computed(() => {
  if (!plan.value || plan.value.applied || !props.canWrite) return false;
  if (!plan.value.toAdd.length && !plan.value.toDelete.length) return false;
  return plan.value.toDelete.length === 0 || props.canDelete;
});

function aclLine(acl: KafkaAcl) {
  return [acl.principal, acl.resourceType, acl.patternType, acl.resourceName, acl.operation, acl.permission, acl.host].join(",");
}
</script>

<template>
  <div class="admin-section">
    <div class="admin-subtabs">
      <button type="button" :class="{ 'is-active': mode === 'template' }" @click="mode = 'template'">{{ t("admin.acl.template") }}</button>
      <button type="button" :class="{ 'is-active': mode === 'csv' }" @click="mode = 'csv'">{{ t("admin.acl.csv") }}</button>
    </div>

    <template v-if="mode === 'template'">
      <div class="admin-subtabs">
        <button v-for="value in (['consumer', 'producer', 'streams'] as const)" :key="value" type="button" :class="{ 'is-active': kind === value }" @click="kind = value; preview = []">{{ t(`admin.acl.${value}`) }}</button>
      </div>
      <div class="kafka-form kafka-form--bare">
        <label class="field"><span>{{ t("admin.acl.principal") }}</span><input v-model="form.principal" type="text" spellcheck="false" /></label>
        <label class="field"><span>{{ t("admin.acl.host") }}</span><input v-model="form.host" type="text" spellcheck="false" /></label>
        <template v-if="kind !== 'streams'">
          <label class="field"><span>{{ t("admin.acl.topics") }}</span><input v-model="form.topics" type="text" spellcheck="false" /></label>
          <label class="field"><span>{{ t("admin.acl.topicsPrefix") }}</span><input v-model="form.topicsPrefix" type="text" spellcheck="false" /></label>
        </template>
        <template v-if="kind === 'consumer'">
          <label class="field"><span>{{ t("admin.acl.groups") }}</span><input v-model="form.groups" type="text" spellcheck="false" /></label>
          <label class="field"><span>{{ t("admin.acl.groupsPrefix") }}</span><input v-model="form.groupsPrefix" type="text" spellcheck="false" /></label>
        </template>
        <template v-if="kind === 'producer'">
          <label class="field"><span>{{ t("admin.acl.transactionalId") }}</span><input v-model="form.transactionalId" type="text" spellcheck="false" /></label>
          <label class="field"><span>{{ t("admin.acl.transactionalIdPrefix") }}</span><input v-model="form.transactionalIdPrefix" type="text" spellcheck="false" /></label>
          <label class="checkbox"><input v-model="form.idempotent" type="checkbox" />{{ t("admin.acl.idempotent") }}</label>
        </template>
        <template v-if="kind === 'streams'">
          <label class="field"><span>{{ t("admin.acl.applicationId") }}</span><input v-model="form.applicationId" type="text" spellcheck="false" /></label>
          <label class="field"><span>{{ t("admin.acl.inputTopics") }}</span><input v-model="form.inputTopics" type="text" spellcheck="false" /></label>
          <label class="field"><span>{{ t("admin.acl.outputTopics") }}</span><input v-model="form.outputTopics" type="text" spellcheck="false" /></label>
        </template>
        <button class="qb-add" type="button" :disabled="busy" @click="runTemplate(true)">{{ t("admin.acl.preview") }}</button>
        <button class="primary-button compact" type="button" :disabled="busy || !canWrite" :title="canWrite ? undefined : t('readOnly')" @click="runTemplate(false)">{{ t("admin.acl.create") }}</button>
      </div>
      <div v-if="preview.length" class="admin-scroll">
        <table class="admin-table">
          <thead><tr><th>Principal</th><th>ResourceType</th><th>PatternType</th><th>ResourceName</th><th>Operation</th><th>Permission</th><th>Host</th></tr></thead>
          <tbody>
            <tr v-for="acl in preview" :key="aclLine(acl)">
              <td class="mono">{{ acl.principal }}</td><td>{{ acl.resourceType }}</td><td>{{ acl.patternType }}</td><td class="mono">{{ acl.resourceName }}</td>
              <td>{{ acl.operation }}</td><td>{{ acl.permission }}</td><td class="mono">{{ acl.host }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <p v-for="line in templateErrors" :key="line" class="form-error">{{ line }}</p>
    </template>

    <template v-else>
      <p class="admin-hint">{{ t("admin.acl.csvHint") }}</p>
      <div class="kafka-form kafka-form--bare">
        <button class="qb-add" type="button" :disabled="busy" @click="exportCsv">{{ t("admin.common.exportCsv") }}</button>
        <button class="qb-add" type="button" @click="fileInput?.click()">{{ t("admin.acl.loadFile") }}</button>
        <input ref="fileInput" type="file" accept=".csv,text/csv,text/plain" hidden @change="loadFile" />
      </div>
      <textarea v-model="csvText" class="admin-code" spellcheck="false" placeholder="Principal,ResourceType,PatternType,ResourceName,Operation,PermissionType,Host" @input="plan = null" />
      <div class="kafka-form kafka-form--bare">
        <button class="qb-add" type="button" :disabled="busy || !csvText.trim()" @click="runSync(true)">{{ t("admin.acl.dryRun") }}</button>
        <button class="danger-button" type="button" :disabled="busy || !canApply" @click="runSync(false)">{{ t("admin.acl.apply") }}</button>
        <span v-if="plan && plan.toDelete.length && !canDelete" class="form-error">{{ t("admin.common.deleteBlockedHint") }}</span>
      </div>
      <template v-if="plan">
        <p v-if="!plan.toAdd.length && !plan.toDelete.length" class="admin-hint">{{ t("admin.acl.inSync") }}</p>
        <template v-else>
          <p class="subpanel-title">{{ t("admin.acl.toAdd", { count: plan.toAdd.length }) }}</p>
          <pre class="admin-code">{{ plan.toAdd.map(aclLine).join("\n") }}</pre>
          <p class="subpanel-title">{{ t("admin.acl.toDelete", { count: plan.toDelete.length }) }}</p>
          <pre class="admin-code">{{ plan.toDelete.map(aclLine).join("\n") }}</pre>
        </template>
        <template v-if="plan.errors.length">
          <p class="subpanel-title">{{ t("admin.acl.errors", { count: plan.errors.length }) }}</p>
          <p v-for="line in plan.errors" :key="line" class="form-error">{{ line }}</p>
        </template>
      </template>
    </template>
  </div>
</template>
