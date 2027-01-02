<script setup lang="ts">
// 左侧状态筛选栏（M28，qBittorrent 风格）：全部 + 各状态计数，点击筛选主列表；
// 底部显示当前全局限速设置（来自 `/api/v1/session`）。

import { computed } from 'vue'
import { useTorrentsStore, type StatusFilter } from '../stores/torrents'
import { useSessionStore } from '../stores/session'
import { t } from '../i18n'
import { formatSpeed } from '../format'

const torrents = useTorrentsStore()
const session = useSessionStore()

/** 筛选条目（`all` 在首位，其余按 qbt 习惯排序：活动任务在前）。 */
const filters: { value: StatusFilter; labelKey: string }[] = [
  { value: 'all', labelKey: 'filter.all' },
  { value: 'downloading', labelKey: 'state.downloading' },
  { value: 'seeding', labelKey: 'state.seeding' },
  { value: 'verifying', labelKey: 'state.verifying' },
  { value: 'queued', labelKey: 'state.queued' },
  { value: 'paused', labelKey: 'state.paused' },
  { value: 'done', labelKey: 'state.done' },
  { value: 'error', labelKey: 'state.error' },
]

/** 当前全局限速摘要：两侧都为 0 时显示「不限」。 */
const globalLimitText = computed(() => {
  const info = session.info
  if (!info) return ''
  if (info.max_down_bps === 0 && info.max_up_bps === 0) return t('sidebar.noGlobalLimit')
  const down = info.max_down_bps > 0 ? formatSpeed(info.max_down_bps) : '∞'
  const up = info.max_up_bps > 0 ? formatSpeed(info.max_up_bps) : '∞'
  return `${t('sidebar.globalLimit')} ↓ ${down} ↑ ${up}`
})
</script>

<template>
  <aside class="sidebar" aria-label="filters">
    <h2 class="sidebar-title">{{ t('sidebar.title') }}</h2>
    <nav class="side-filters" role="navigation" :aria-label="t('sidebar.title')">
      <button
        v-for="filter in filters"
        :key="filter.value"
        type="button"
        class="side-item"
        :class="{ active: torrents.statusFilter === filter.value }"
        :aria-pressed="torrents.statusFilter === filter.value"
        :data-testid="`filter-${filter.value}`"
        @click="torrents.setStatusFilter(filter.value)"
      >
        <span
          class="state-dot"
          :class="filter.value === 'all' ? 'state-dot-all' : `state-dot-${filter.value}`"
          aria-hidden="true"
        />
        <span class="side-label">{{ t(filter.labelKey) }}</span>
        <span class="side-count" :data-testid="`filter-count-${filter.value}`">
          {{ torrents.counts[filter.value] }}
        </span>
      </button>
    </nav>
    <div v-if="globalLimitText" class="sidebar-footer" data-testid="global-limit">
      {{ globalLimitText }}
    </div>
  </aside>
</template>
