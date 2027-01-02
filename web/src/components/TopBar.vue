<script setup lang="ts">
// 顶部工具栏（M28，qBittorrent 风格）：品牌、连接状态、全局速度摘要、添加/暂停/恢复/删除/设置/
// 主题与语言切换。批量暂停/恢复/删除作用于当前多选集合；删除经确认对话框（DeleteModal）。

import { computed } from 'vue'
import { NButton, NDropdown, NTooltip, useMessage, type DropdownOption } from 'naive-ui'
import Icon from './Icon.vue'
import { useTorrentsStore } from '../stores/torrents'
import { useUiStore, type ThemeMode } from '../stores/ui'
import { locale, setLocale, t, type Locale } from '../i18n'
import { formatSpeed } from '../format'

defineProps<{
  /** 是否正在上传 `.torrent`（AppShell 维护，用于按钮加载态）。 */
  uploading: boolean
}>()

const emit = defineEmits<{
  /** 请求打开文件选择框（AppShell 持有隐藏的 file input）。 */
  (e: 'add'): void
}>()

const torrents = useTorrentsStore()
const ui = useUiStore()
const message = useMessage()

const selectedIds = computed(() => [...torrents.selectedIds])
const hasSelection = computed(() => selectedIds.value.length > 0)
const totalDown = computed(() => torrents.all.reduce((sum, item) => sum + item.down_bps, 0))
const totalUp = computed(() => torrents.all.reduce((sum, item) => sum + item.up_bps, 0))

/** 当前主题图标（按模式显示 sun / moon / monitor）。 */
const themeIcon = computed(() => {
  if (ui.themeMode === 'light') return 'sun'
  if (ui.themeMode === 'dark') return 'moon'
  return 'monitor'
})

const themeOptions = computed<DropdownOption[]>(() => [
  { label: t('theme.light'), key: 'light' },
  { label: t('theme.dark'), key: 'dark' },
  { label: t('theme.auto'), key: 'auto' },
])

const languageOptions = computed<DropdownOption[]>(() => [
  { label: t('lang.zh'), key: 'zh' },
  { label: t('lang.en'), key: 'en' },
])

const connectionText = computed(() => {
  if (torrents.connection === 'connected') return t('conn.connected')
  if (torrents.connection === 'connecting') return t('conn.connecting')
  return t('conn.disconnected')
})

function onThemeSelect(key: string): void {
  ui.setThemeMode(key as ThemeMode)
}

function onLanguageSelect(key: string): void {
  setLocale(key as Locale)
}

/** 批量暂停选中的 torrent；失败时用全局消息提示首个错误。 */
async function pauseSelected(): Promise<void> {
  if (!hasSelection.value) return
  const errors = await torrents.pause(selectedIds.value)
  if (errors.length > 0) message.error(errors[0])
}

/** 批量恢复选中的 torrent。 */
async function resumeSelected(): Promise<void> {
  if (!hasSelection.value) return
  const errors = await torrents.resume(selectedIds.value)
  if (errors.length > 0) message.error(errors[0])
}

/** 请求删除选中的 torrent（弹出确认对话框）。 */
function deleteSelected(): void {
  if (!hasSelection.value) return
  ui.requestDelete(selectedIds.value)
}
</script>

<template>
  <header class="topbar" role="banner">
    <div class="brand">
      <Icon name="waves" :size="22" class="brand-icon" />
      <span class="brand-name">shoals</span>
      <span class="brand-sub">{{ t('app.subtitle') }}</span>
    </div>

    <div class="topbar-spacer" />

    <div class="topbar-stats">
      <span class="global-speed" data-testid="global-speed" :title="t('col.down') + ' / ' + t('col.up')">
        <span class="speed-down">↓ {{ formatSpeed(totalDown) }}</span>
        <span class="speed-up">↑ {{ formatSpeed(totalUp) }}</span>
      </span>
      <NTooltip>
        <template #trigger>
          <span
            class="conn-dot"
            :class="`conn-${torrents.connection}`"
            role="status"
            :aria-label="connectionText"
            data-testid="conn-status"
          />
        </template>
        {{ connectionText }}
      </NTooltip>
    </div>

    <div class="topbar-actions" role="toolbar" :aria-label="'toolbar'">
      <NButton
        type="primary"
        size="small"
        :loading="uploading"
        :aria-label="t('toolbar.add')"
        :title="t('toolbar.add')"
        data-testid="add-torrent"
        @click="emit('add')"
      >
        <template #icon><Icon name="plus" /></template>
        <span class="btn-label">{{ uploading ? t('toolbar.uploading') : t('toolbar.add') }}</span>
      </NButton>
      <NButton
        size="small"
        secondary
        :disabled="!hasSelection"
        :aria-label="t('toolbar.pause')"
        :title="t('toolbar.pause')"
        data-testid="toolbar-pause"
        @click="pauseSelected"
      >
        <template #icon><Icon name="pause" /></template>
        <span class="btn-label">{{ t('toolbar.pause') }}</span>
      </NButton>
      <NButton
        size="small"
        secondary
        :disabled="!hasSelection"
        :aria-label="t('toolbar.resume')"
        :title="t('toolbar.resume')"
        data-testid="toolbar-resume"
        @click="resumeSelected"
      >
        <template #icon><Icon name="play" /></template>
        <span class="btn-label">{{ t('toolbar.resume') }}</span>
      </NButton>
      <NButton
        size="small"
        secondary
        type="error"
        :disabled="!hasSelection"
        :aria-label="t('toolbar.delete')"
        :title="t('toolbar.delete')"
        data-testid="toolbar-delete"
        @click="deleteSelected"
      >
        <template #icon><Icon name="trash" /></template>
        <span class="btn-label">{{ t('toolbar.delete') }}</span>
      </NButton>

      <span class="topbar-divider" aria-hidden="true" />

      <NButton
        size="small"
        quaternary
        :aria-label="t('toolbar.settings')"
        :title="t('toolbar.settings')"
        data-testid="toolbar-settings"
        @click="ui.settingsOpen = true"
      >
        <template #icon><Icon name="settings" /></template>
        <span class="btn-label">{{ t('toolbar.settings') }}</span>
      </NButton>

      <NDropdown :options="themeOptions" trigger="click" @select="onThemeSelect">
        <NButton
          size="small"
          quaternary
          :aria-label="t('toolbar.theme')"
          :title="t('toolbar.theme')"
          data-testid="theme-menu"
        >
          <template #icon><Icon :name="themeIcon" /></template>
        </NButton>
      </NDropdown>
      <NDropdown :options="languageOptions" trigger="click" @select="onLanguageSelect">
        <NButton
          size="small"
          quaternary
          :aria-label="t('toolbar.language')"
          :title="t('toolbar.language')"
          data-testid="lang-menu"
        >
          <template #icon><Icon name="globe" /></template>
          <span class="btn-label">{{ locale === 'zh' ? '中' : 'EN' }}</span>
        </NButton>
      </NDropdown>
    </div>
  </header>
</template>
