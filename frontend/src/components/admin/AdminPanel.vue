<script setup lang="ts">
// Admin 面板（Kafbat parity 管理面扩展）：集群概览 / Topic 工具 / 消费延迟 /
// ACL 工具 / 配额。子视图首次进入才挂载，之后 v-show 常驻保状态。
import { ref, watch } from "vue";
import type { KafkaTopic } from "../../lib/api";
import { t } from "../../lib/i18n";
import ClusterOverview from "./ClusterOverview.vue";
import TopicTools from "./TopicTools.vue";
import GroupLag from "./GroupLag.vue";
import AclTools from "./AclTools.vue";
import QuotasView from "./QuotasView.vue";

type Section = "cluster" | "topic" | "lag" | "acl" | "quotas";

const props = defineProps<{
  topics: KafkaTopic[];
  canWrite: boolean;
  canDelete: boolean;
  /** 从 Topics 面板跳转时预选的 topic（进入 Topic 工具子视图）。 */
  requestedTopic?: string;
}>();

const emit = defineEmits<{
  (e: "error", message: string): void;
  (e: "notify", message: string): void;
  (e: "topics-changed"): void;
}>();

const SECTIONS: Section[] = ["cluster", "topic", "lag", "acl", "quotas"];
const section = ref<Section>("cluster");
const visited = ref(new Set<Section>(["cluster"]));

function open(next: Section) {
  section.value = next;
  visited.value.add(next);
}

watch(
  () => props.requestedTopic,
  (topic) => {
    if (topic) open("topic");
  },
  { immediate: true },
);
</script>

<template>
  <section class="section-block panel-fill admin-panel">
    <nav class="tab-bar admin-tabs">
      <button v-for="key in SECTIONS" :key="key" type="button" :class="{ 'is-active': section === key }" @click="open(key)">
        {{ t(`admin.sections.${key}`) }}
      </button>
      <span class="tab-spacer" />
      <span v-if="!canWrite" class="badge">{{ t("admin.common.readOnlyHint") }}</span>
    </nav>
    <div class="admin-body">
      <ClusterOverview v-if="visited.has('cluster')" v-show="section === 'cluster'" :can-write="canWrite" @error="emit('error', $event)" @notify="emit('notify', $event)" />
      <TopicTools
        v-if="visited.has('topic')"
        v-show="section === 'topic'"
        :topics="topics"
        :can-write="canWrite"
        :can-delete="canDelete"
        :requested-topic="requestedTopic"
        @error="emit('error', $event)"
        @notify="emit('notify', $event)"
        @topics-changed="emit('topics-changed')"
      />
      <GroupLag v-if="visited.has('lag')" v-show="section === 'lag'" :can-delete="canWrite && canDelete" @error="emit('error', $event)" @notify="emit('notify', $event)" />
      <AclTools v-if="visited.has('acl')" v-show="section === 'acl'" :can-write="canWrite" :can-delete="canDelete" @error="emit('error', $event)" @notify="emit('notify', $event)" />
      <QuotasView v-if="visited.has('quotas')" v-show="section === 'quotas'" :can-write="canWrite" @error="emit('error', $event)" @notify="emit('notify', $event)" />
    </div>
  </section>
</template>

<style scoped>
.admin-panel { display: flex; min-height: 0; flex-direction: column; }
.admin-body { display: flex; min-height: 0; flex: 1; flex-direction: column; overflow: auto; }
</style>

<style>
/* Admin 子视图共享样式（非 scoped：五个子组件共用）。 */
.admin-section { display: flex; min-height: 0; flex-direction: column; gap: 10px; padding: var(--space-3); }
.admin-stats { display: grid; grid-template-columns: repeat(auto-fill, minmax(130px, 1fr)); gap: 8px; }
.admin-stat { display: flex; flex-direction: column; gap: 2px; border: 1px solid var(--border); border-radius: 6px; padding: 6px 8px; }
.admin-stat span { color: var(--muted-foreground); font-size: 10px; }
.admin-stat strong { font-size: 15px; font-variant-numeric: tabular-nums; }
.admin-stat.is-warn strong { color: var(--warning); }
.admin-stat.is-bad strong { color: var(--destructive); }
.admin-table { width: 100%; border-collapse: collapse; font-size: 11px; }
.admin-table th, .admin-table td { border-bottom: 1px solid color-mix(in srgb, var(--border) 55%, transparent); padding: 4px 6px; text-align: left; vertical-align: top; }
.admin-table th { position: sticky; top: 0; z-index: 1; background: var(--background); color: var(--muted-foreground); font-size: 10px; font-weight: 500; text-transform: uppercase; }
.admin-table td.num, .admin-table th.num { text-align: right; font-variant-numeric: tabular-nums; }
.admin-table input { width: 100%; min-width: 80px; height: 22px; border: 1px solid var(--border); border-radius: 4px; padding: 2px 6px; background: var(--background); color: var(--foreground); font-size: 11px; }
.admin-scroll { min-height: 0; max-height: 420px; overflow: auto; border: 1px solid var(--border); border-radius: 6px; }
.admin-row-actions { display: inline-flex; gap: 4px; }
.admin-subtabs { display: inline-flex; border: 1px solid var(--border); border-radius: 4px; overflow: hidden; align-self: flex-start; }
.admin-subtabs button { border: 0; border-right: 1px solid var(--border); padding: 3px 10px; background: transparent; color: var(--muted-foreground); font-size: 11px; cursor: pointer; }
.admin-subtabs button:last-child { border-right: 0; }
.admin-subtabs button.is-active { background: var(--accent); color: var(--accent-foreground); font-weight: 600; }
.admin-hint { margin: 0; color: var(--muted-foreground); font-size: 11px; }
.admin-progress { height: 6px; border-radius: 999px; background: color-mix(in srgb, var(--muted-foreground) 20%, transparent); overflow: hidden; }
.admin-progress > div { height: 100%; background: var(--primary); transition: width .3s; }
.admin-bars { display: flex; height: 80px; align-items: flex-end; gap: 1px; border-bottom: 1px solid var(--border); }
.admin-bars > div { flex: 1; min-width: 1px; background: color-mix(in srgb, var(--primary) 70%, transparent); }
.admin-code { width: 100%; min-height: 140px; border: 1px solid var(--border); border-radius: 4px; padding: 6px; background: var(--background); color: var(--foreground); font-family: var(--mono-font-family); font-size: 11px; resize: vertical; }
</style>
