<script setup lang="ts">
// CEL smart filter editor (kafbat parity): script textarea plus an inline
// test against a hand-written sample (kafka/messages/filter/test, kafbat
// executeSmartFilterTest). Evaluation runs in the backend, so the result is
// exactly what a consume would do.
import { ref } from "vue";
import { kafkaApi, type FilterTestResult } from "../lib/api";
import { t } from "../lib/i18n";

const model = defineModel<string>({ required: true });
defineProps<{ disabled?: boolean }>();

const testOpen = ref(false);
const sampleKey = ref("");
const sampleValue = ref('{"status":"FAILED"}');
const sampleHeaders = ref("{}");
const running = ref(false);
const outcome = ref<FilterTestResult | null>(null);

function parseHeaders(): Record<string, string> | null {
  const text = sampleHeaders.value.trim();
  if (!text) return {};
  try {
    const parsed: unknown = JSON.parse(text);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    if (Object.values(parsed).some((value) => typeof value !== "string")) return null;
    return parsed as Record<string, string>;
  } catch {
    return null;
  }
}

async function runTest() {
  const headers = parseHeaders();
  if (!headers) {
    outcome.value = { result: false, error: t("cel.headersInvalid") };
    return;
  }
  running.value = true;
  try {
    outcome.value = await kafkaApi.messagesFilterTest({
      filterCode: model.value,
      ...(sampleKey.value ? { key: sampleKey.value } : {}),
      ...(sampleValue.value ? { value: sampleValue.value } : {}),
      headers,
    });
  } catch (cause) {
    outcome.value = { result: false, error: cause instanceof Error ? cause.message : String(cause) };
  } finally {
    running.value = false;
  }
}
</script>

<template>
  <div class="cel-filter">
    <div class="filter-head">
      <span>{{ t("cel.title") }}</span>
      <button type="button" class="cel-test-toggle" :disabled="disabled" :aria-expanded="testOpen" @click="testOpen = !testOpen">{{ t("cel.test") }}</button>
    </div>
    <textarea
      v-model="model"
      class="cel-script"
      rows="2"
      spellcheck="false"
      :disabled="disabled"
      :aria-label="t('cel.title')"
      placeholder='record.value.status == "FAILED"'
    />
    <p class="hint">{{ t("cel.help") }}</p>
    <div v-if="testOpen" class="cel-test">
      <label class="field"><span>{{ t("cel.sampleKey") }}</span><input v-model="sampleKey" type="text" spellcheck="false" /></label>
      <label class="field"><span>{{ t("cel.sampleValue") }}</span><textarea v-model="sampleValue" rows="3" spellcheck="false" /></label>
      <label class="field"><span>{{ t("cel.sampleHeaders") }}</span><input v-model="sampleHeaders" type="text" spellcheck="false" /></label>
      <div class="cel-test-actions">
        <button type="button" class="cel-run" :disabled="running || !model.trim()" @click="runTest">{{ t("cel.run") }}</button>
        <span v-if="outcome" role="status" class="badge" :class="{ 'badge-warn': outcome.error || !outcome.result }">
          {{ outcome.error ? outcome.error : outcome.result ? t("cel.matched") : t("cel.notMatched") }}
        </span>
      </div>
    </div>
  </div>
</template>

<style scoped>
.cel-filter { display: flex; flex-direction: column; gap: 6px; margin-top: 8px; }
.cel-script { width: 100%; font-family: var(--font-mono, monospace); resize: vertical; }
.cel-test { display: flex; flex-direction: column; gap: 6px; padding: 8px; border: 1px dashed var(--border); border-radius: 6px; }
.cel-test textarea { width: 100%; font-family: var(--font-mono, monospace); resize: vertical; }
.cel-test-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
</style>
