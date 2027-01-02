<script setup lang="ts">
// torrent 主列表（M28，qBittorrent 风格表格）：
// - 搜索框（名称/info_hash）、可点击列头排序（`aria-sort`）、多选（表头全选 visible 列表）；
// - 列：选择框、名称（含 info_hash 片段与错误行）、大小、进度条+百分比、状态、peers、
//   下载/上传速度、已下载、行内快捷操作（暂停/恢复/删除）；
// - 点击行或键盘 Enter/Space 打开右侧详情抽屉（hash 路由 `#/torrent/<id>`）。

import { computed } from 'vue'
import { NButton, NCheckbox, NInput, NProgress, useMessage } from 'naive-ui'
import Icon from './Icon.vue'
import { useTorrentsStore, type SortKey } from '../stores/torrents'
import { useUiStore } from '../stores/ui'
import { t } from '../i18n'
import { formatBytes, formatPercent, formatSpeed } from '../format'
import type { TorrentState, TorrentSummary } from '../api'

const emit = defineEmits<{
  /** 空状态中的「添加 Torrent」按钮：请求打开文件选择框。 */
  (e: 'add'): void
}>()

const torrents = useTorrentsStore()
const ui = useUiStore()
const message = useMessage()

/** 可排序列定义（key 对应排序键，labelKey 对应 i18n 文案）。 */
const columns: { key: SortKey; labelKey: string; numeric: boolean }[] = [
  { key: 'name', labelKey: 'col.name', numeric: false },
  { key: 'size', labelKey: 'col.size', numeric: true },
  { key: 'progress', labelKey: 'col.progress', numeric: true },
  { key: 'state', labelKey: 'col.state', numeric: false },
  { key: 'peers', labelKey: 'col.peers', numeric: true },
  { key: 'down', labelKey: 'col.down', numeric: true },
  { key: 'up', labelKey: 'col.up', numeric: true },
  { key: 'downloaded', labelKey: 'col.downloaded', numeric: true },
]

/** 可暂停的状态（与后端 pause 允许的状态一致）。 */
const PAUSABLE: TorrentState[] = ['queued', 'verifying', 'downloading', 'seeding']

function canPause(state: TorrentState): boolean {
  return PAUSABLE.includes(state)
}

function canResume(state: TorrentState): boolean {
  return state === 'paused'
}

/** 列头的 `aria-sort` 值（非当前排序列为 none）。 */
function ariaSort(key: SortKey): 'ascending' | 'descending' | 'none' {
  if (torrents.sortKey !== key) return 'none'
  return torrents.sortOrder === 'asc' ? 'ascending' : 'descending'
}

/** 进度条状态：完成/做种为 success，出错为 error，其余默认。 */
function progressStatus(item: TorrentSummary): 'default' | 'success' | 'error' {
  if (item.state === 'error') return 'error'
  if (item.state === 'done' || item.state === 'seeding') return 'success'
  return 'default'
}

/** 行内名称下方显示的短 hash（前 12 位）。 */
function shortHash(hash: string): string {
  return hash.length > 12 ? `${hash.slice(0, 12)}…` : hash
}

/** 文件名扩展名（小写，无扩展名时为空串）。 */
function fileExt(name: string): string {
  const dot = name.lastIndexOf('.')
  return dot > 0 && dot < name.length - 1 ? name.slice(dot + 1).toLowerCase() : ''
}

/** 文件类型色调（纯视觉，用于名称前的类型徽标）：安装包/镜像、压缩包、程序包、视频、其他。 */
function fileKind(name: string): string {
  const ext = fileExt(name)
  if (['iso', 'img', 'dmg', 'vhd', 'vhdx'].includes(ext)) return 'iso'
  if (['zip', 'rar', '7z', 'tar', 'gz', 'bz2', 'xz'].includes(ext)) return 'archive'
  if (['msi', 'exe', 'deb', 'rpm', 'apk', 'pkg', 'appimage'].includes(ext)) return 'pkg'
  if (['mkv', 'mp4', 'avi', 'mov', 'webm', 'm4v', 'ts', 'flv', 'wmv'].includes(ext)) return 'video'
  return 'file'
}

/** 徽标文字：扩展名前 4 位大写（如 ISO / ZIP / MKV），无扩展名显示 FILE。 */
function fileGlyph(name: string): string {
  const ext = fileExt(name)
  return ext ? ext.slice(0, 4).toUpperCase() : 'FILE'
}

function openRow(id: number): void {
  ui.openDetail(id)
}

/** 行内暂停：调用 store 并提示失败。 */
async function pauseRow(item: TorrentSummary): Promise<void> {
  const errors = await torrents.pause([item.id])
  if (errors.length > 0) message.error(errors[0])
}

/** 行内恢复。 */
async function resumeRow(item: TorrentSummary): Promise<void> {
  const errors = await torrents.resume([item.id])
  if (errors.length > 0) message.error(errors[0])
}

/** 行内删除（弹出确认对话框）。 */
function deleteRow(item: TorrentSummary): void {
  ui.requestDelete([item.id])
}

const selectedCount = computed(() => torrents.selectedIds.size)
</script>

<template>
  <section class="list-panel">
    <div class="list-toolbar">
      <div class="search-box" data-testid="search-box">
        <NInput
          v-model:value="torrents.search"
          size="medium"
          clearable
          :placeholder="t('search.placeholder')"
          :input-props="{ 'aria-label': t('search.aria') }"
        >
          <template #prefix><Icon name="search" :size="14" /></template>
        </NInput>
      </div>
      <span class="muted list-count" data-testid="list-count">
        {{ torrents.visible.length }} / {{ torrents.all.length }}
      </span>
      <span v-if="selectedCount > 0" class="muted selected-count">
        {{ selectedCount }}
      </span>
      <span class="list-hint">
        <Icon name="info" :size="13" />
        {{ t('list.openHint') }}
      </span>
    </div>

    <div v-if="torrents.loading && torrents.all.length === 0" class="empty empty-plain" data-testid="loading-state">
      {{ t('list.loading') }}
    </div>

    <div v-else-if="torrents.all.length === 0" class="empty" data-testid="empty-state">
      <div class="empty-art" aria-hidden="true">
        <span class="empty-ring ring-c" />
        <span class="empty-ring ring-a" />
        <span class="empty-ring ring-b" />
        <span class="empty-art-icon"><Icon name="waves" :size="30" /></span>
      </div>
      <p class="empty-title">{{ t('list.emptyTitle') }}</p>
      <p class="muted">{{ t('list.emptyHint') }}</p>
      <NButton type="primary" size="medium" data-testid="empty-add" @click="emit('add')">
        <template #icon><Icon name="plus" /></template>
        {{ t('toolbar.add') }}
      </NButton>
    </div>

    <div v-else-if="torrents.visible.length === 0" class="empty empty-plain" data-testid="no-match">
      <div class="empty-art empty-art-sm" aria-hidden="true">
        <span class="empty-ring ring-a" />
        <span class="empty-ring ring-b" />
        <span class="empty-art-icon"><Icon name="search" :size="21" /></span>
      </div>
      <p class="empty-title">{{ t('list.noMatch') }}</p>
      <p class="muted">{{ t('list.noMatchHint') }}</p>
    </div>

    <div v-else class="table-wrap">
      <table class="torrent-table" data-testid="torrent-table">
        <thead>
          <tr>
            <th class="col-check">
              <NCheckbox
                :checked="torrents.allVisibleSelected"
                :indeterminate="torrents.someVisibleSelected"
                :aria-label="t('table.selectAll')"
                @update:checked="(checked) => torrents.selectAllVisible(checked)"
              />
            </th>
            <th
              v-for="col in columns"
              :key="col.key"
              :class="[`col-${col.key}`, { num: col.numeric }]"
              :aria-sort="ariaSort(col.key)"
              :data-testid="`col-${col.key}`"
            >
              <button type="button" class="th-btn" @click="torrents.toggleSort(col.key)">
                <span>{{ t(col.labelKey) }}</span>
                <span v-if="torrents.sortKey === col.key" class="sort-mark" aria-hidden="true">
                  {{ torrents.sortOrder === 'asc' ? '▲' : '▼' }}
                </span>
              </button>
            </th>
            <th class="col-actions">{{ t('col.actions') }}</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="item in torrents.visible"
            :key="item.id"
            class="torrent-row"
            :class="{
              selected: torrents.selectedIds.has(item.id),
              active: ui.detailId === item.id,
            }"
            :data-testid="'torrent-row'"
            :data-id="item.id"
            :data-state="item.state"
            tabindex="0"
            :aria-label="t('row.open', { name: item.name })"
            :aria-selected="torrents.selectedIds.has(item.id)"
            @click="openRow(item.id)"
              @keydown.enter.prevent.self="openRow(item.id)"
            @keydown.space.prevent.self="openRow(item.id)"
          >
            <td class="col-check" @click.stop>
              <NCheckbox
                :checked="torrents.selectedIds.has(item.id)"
                :aria-label="t('table.selectRow', { name: item.name })"
                @update:checked="(checked) => torrents.setSelected(item.id, checked)"
              />
            </td>
            <td class="col-name">
              <div class="name-row">
                <span class="file-badge" :class="`file-${fileKind(item.name)}`" aria-hidden="true">
                  {{ fileGlyph(item.name) }}
                </span>
                <div class="name-cell">
                  <span class="name-text" :title="item.name">{{ item.name }}</span>
                  <span class="hash-text" :title="item.info_hash">{{ shortHash(item.info_hash) }}</span>
                </div>
                <span class="row-chevron" aria-hidden="true"><Icon name="chevron" :size="15" /></span>
              </div>
              <div v-if="item.error" class="row-error" :title="item.error">{{ item.error }}</div>
            </td>
            <td class="num">{{ formatBytes(item.total_bytes) }}</td>
            <td>
              <div class="progress-cell">
                <NProgress
                  type="line"
                  :percentage="Math.round(item.progress * 100)"
                  :show-indicator="false"
                  :status="progressStatus(item)"
                  :height="6"
                  :border-radius="3"
                />
                <span class="pct">{{ formatPercent(item.progress) }}</span>
              </div>
            </td>
            <td>
              <span class="state-tag" :class="`state-${item.state}`" data-testid="row-state">
                {{ t(`state.${item.state}`) }}
              </span>
            </td>
            <td class="num">{{ item.peers }}</td>
            <td class="num">{{ formatSpeed(item.down_bps) }}</td>
            <td class="num">{{ formatSpeed(item.up_bps) }}</td>
            <td class="num">{{ formatBytes(item.downloaded_bytes) }}</td>
            <td class="col-actions" @click.stop>
              <NButton
                v-if="canResume(item.state)"
                quaternary
                circle
                size="tiny"
                :title="t('row.resume', { name: item.name })"
                :aria-label="t('row.resume', { name: item.name })"
                data-testid="row-resume"
                @click="resumeRow(item)"
              >
                <template #icon><Icon name="play" :size="14" /></template>
              </NButton>
              <NButton
                v-if="canPause(item.state)"
                quaternary
                circle
                size="tiny"
                :title="t('row.pause', { name: item.name })"
                :aria-label="t('row.pause', { name: item.name })"
                data-testid="row-pause"
                @click="pauseRow(item)"
              >
                <template #icon><Icon name="pause" :size="14" /></template>
              </NButton>
              <NButton
                quaternary
                circle
                size="tiny"
                type="error"
                :title="t('row.delete', { name: item.name })"
                :aria-label="t('row.delete', { name: item.name })"
                data-testid="row-delete"
                @click="deleteRow(item)"
              >
                <template #icon><Icon name="trash" :size="14" /></template>
              </NButton>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>
</template>
