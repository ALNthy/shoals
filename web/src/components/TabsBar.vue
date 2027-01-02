<script setup lang="ts">
// 可访问的标签栏（M28）：用于详情抽屉与设置对话框，替代 Naive UI NTabs 以提供明确的
// role=tablist / role=tab / aria-selected 语义（按钮天然可键盘聚焦与 Enter/Space 触发）。

/** 标签项（键与内容区的 v-if 条件对应）。 */
interface TabItem {
  /** 标签键。 */
  key: string
  /** 标签文案（已本地化）。 */
  label: string
}

defineProps<{
  /** 标签列表。 */
  tabs: TabItem[]
  /** 当前激活的标签键。 */
  active: string
}>()

const emit = defineEmits<{
  /** 标签切换（v-model:active）。 */
  (e: 'update:active', key: string): void
}>()
</script>

<template>
  <div class="tabs-bar" role="tablist">
    <button
      v-for="tab in tabs"
      :key="tab.key"
      type="button"
      role="tab"
      class="tabs-tab"
      :class="{ active: tab.key === active }"
      :aria-selected="tab.key === active"
      :data-testid="`tab-${tab.key}`"
      @click="emit('update:active', tab.key)"
    >
      {{ tab.label }}
    </button>
  </div>
</template>
