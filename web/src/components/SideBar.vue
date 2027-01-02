<script setup lang="ts">
// 左侧导航（海雾浅滩主题）：品牌、状态筛选（全部 + 各状态计数）、底部连接状态与全局限速。
// 筛选行为与原 M28 一致，仅调整了信息层级：连接状态从顶栏移到侧栏底部状态区。

import { computed } from 'vue'
import { NTooltip } from 'naive-ui'
import Icon from './Icon.vue'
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

/** 后端连接状态文案（连接点与提示共用）。 */
const connectionText = computed(() => {
  if (torrents.connection === 'connected') return t('conn.connected')
  if (torrents.connection === 'connecting') return t('conn.connecting')
  return t('conn.disconnected')
})
</script>

<template>
  <aside class="sidebar" aria-label="filters">
    <div class="brand">
      <span class="brand-mark" aria-hidden="true">
        <Icon name="waves" :size="23" />
      </span>
      <span class="brand-copy">
        <span class="brand-name">shoals</span>
        <span class="brand-sub">{{ t('app.subtitle') }}</span>
      </span>
    </div>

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

    <div class="sidebar-foot">
      <NTooltip>
        <template #trigger>
          <span
            class="conn-line"
            role="status"
            :aria-label="connectionText"
            data-testid="conn-status"
          >
            <span
              class="conn-dot"
              :class="`conn-${torrents.connection}`"
              aria-hidden="true"
            />
            <span class="conn-text">{{ connectionText }}</span>
          </span>
        </template>
        {{ connectionText }}
      </NTooltip>
      <div v-if="globalLimitText" class="sidebar-footer" data-testid="global-limit">
        {{ globalLimitText }}
      </div>
    </div>
  </aside>
</template>
