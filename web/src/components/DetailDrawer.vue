<script setup lang="ts">
// 详情抽屉（M28，qBittorrent 详情面板的标签页形态）：
// - 概览（含保存路径 out_dir、限速摘要）、文件（优先级 skip/normal/high 下拉即保存）、
//   Peers（方向/传输/加密/速度/字节；打开时 store 每 1 s 刷新详情）、Trackers（层级/URL）、限速；
// - 头部显示实时摘要与暂停/恢复/删除操作；Esc 或点遮罩关闭（同步清空 hash 路由）。

import { computed, ref, watch } from 'vue'
import {
  NButton,
  NDescriptions,
  NDescriptionsItem,
  NDrawer,
  NDrawerContent,
  NInputNumber,
  useMessage,
} from 'naive-ui'
import { ApiError, type FilePriority, type TorrentDetail, type TorrentState, type TorrentSummary } from '../api'
import Icon from './Icon.vue'
import TabsBar from './TabsBar.vue'
import { useTorrentsStore } from '../stores/torrents'
import { useUiStore } from '../stores/ui'
import { t } from '../i18n'
import { bpsToKbps, formatBytes, formatPercent, formatSpeed, kbpsToBps } from '../format'

const ui = useUiStore()
const torrents = useTorrentsStore()
const message = useMessage()

/** 当前标签页（TabsBar 的键）。 */
const activeTab = ref<string>('overview')
/** 每 torrent 限速输入（KB/s；null 视为 0）。 */
const downKbps = ref<number | null>(0)
const upKbps = ref<number | null>(0)
/** 文件优先级更新中（防止并发提交）。 */
const savingFiles = ref(false)
/** 每 torrent 限速保存中。 */
const savingLimits = ref(false)

const show = computed(() => ui.detailId !== null)
const currentId = computed(() => ui.detailId)

/** 实时摘要：优先 SSE 维护的摘要，退回详情快照。 */
const live = computed<TorrentSummary | null>(() => {
  const id = currentId.value
  if (id === null) return null
  return torrents.summaryOf(id) ?? (torrents.detail?.id === id ? torrents.detail : null)
})

/** 当前 id 对应的详情（过期 id 的详情不显示）。 */
const detail = computed<TorrentDetail | null>(() => {
  const id = currentId.value
  if (id === null || torrents.detail?.id !== id) return null
  return torrents.detail
})

/** 打开/切换 torrent 时加载详情并启动每秒刷新；关闭时停止刷新。 */
watch(
  () => ui.detailId,
  (id) => {
    if (id === null) {
      torrents.stopDetailPolling()
      return
    }
    activeTab.value = 'overview'
    void torrents.loadDetail(id)
    torrents.startDetailPolling(id)
  },
  { immediate: true },
)

/** 详情中的限速值变化时同步输入框（每秒刷新时值未变不会覆盖用户输入）。 */
watch(
  () => (detail.value ? `${detail.value.id}:${detail.value.max_down_bps}:${detail.value.max_up_bps}` : ''),
  () => {
    downKbps.value = bpsToKbps(detail.value?.max_down_bps ?? 0)
    upKbps.value = bpsToKbps(detail.value?.max_up_bps ?? 0)
  },
  { immediate: true },
)

function canPause(state: TorrentState): boolean {
  return state === 'queued' || state === 'verifying' || state === 'downloading' || state === 'seeding'
}

function canResume(state: TorrentState): boolean {
  return state === 'paused'
}

/** NDrawer 的显示变化：用户按 Esc/遮罩/关闭按钮时清空详情 id。 */
function onShowChange(value: boolean): void {
  if (!value) ui.openDetail(null)
}

async function pause(): Promise<void> {
  if (!live.value) return
  const errors = await torrents.pause([live.value.id])
  if (errors.length > 0) message.error(errors[0])
}

async function resume(): Promise<void> {
  if (!live.value) return
  const errors = await torrents.resume([live.value.id])
  if (errors.length > 0) message.error(errors[0])
}

function askDelete(): void {
  if (live.value) ui.requestDelete([live.value.id])
}

/** 详情标签项（含文件/Peers/Trackers 数量）。 */
const tabs = computed(() => [
  { key: 'overview', label: t('detail.tab.overview') },
  {
    key: 'files',
    label: `${t('detail.tab.files')}${detail.value ? ` (${detail.value.files.length})` : ''}`,
  },
  {
    key: 'peers',
    label: `${t('detail.tab.peers')}${detail.value ? ` (${detail.value.peer_list.length})` : ''}`,
  },
  {
    key: 'trackers',
    label: `${t('detail.tab.trackers')}${detail.value ? ` (${detail.value.trackers.length})` : ''}`,
  },
  { key: 'limits', label: t('detail.tab.limits') },
])

/** 概览中的限速摘要文本。 */
const limitsSummary = computed(() => {
  const value = detail.value
  if (!value) return '—'
  if (value.max_down_bps === 0 && value.max_up_bps === 0) return t('detail.overview.limitsNone')
  const down = value.max_down_bps > 0 ? formatSpeed(value.max_down_bps) : '∞'
  const up = value.max_up_bps > 0 ? formatSpeed(value.max_up_bps) : '∞'
  return `↓ ${down} ↑ ${up}`
})

/** 修改单个文件的优先级：提交完整优先级数组；失败时恢复下拉框显示并提示。 */
async function onPriorityChange(index: number, event: Event): Promise<void> {
  const select = event.target as HTMLSelectElement
  const value = detail.value
  const id = currentId.value
  if (!value || id === null || savingFiles.value) return
  const files = value.files
  const target = files[index]
  if (!target) return
  const next = value.files.map((file, i) =>
    i === index ? (select.value as FilePriority) : file.priority,
  )
  savingFiles.value = true
  try {
    await torrents.updatePriorities(id, next)
  } catch (err) {
    select.value = target.priority
    message.error(err instanceof ApiError ? err.message : t('detail.files.failed'))
  } finally {
    savingFiles.value = false
  }
}

/** 保存每 torrent 限速（KB/s → 字节/秒；0 = 不单独限制）。 */
async function saveLimits(): Promise<void> {
  const id = currentId.value
  if (id === null || savingLimits.value) return
  savingLimits.value = true
  try {
    await torrents.updateLimits(id, kbpsToBps(downKbps.value ?? 0), kbpsToBps(upKbps.value ?? 0))
    message.success(t('detail.limits.saved'))
  } catch (err) {
    message.error(err instanceof ApiError ? err.message : t('detail.limits.failed'))
  } finally {
    savingLimits.value = false
  }
}
</script>

<template>
  <NDrawer
    :show="show"
    :width="'min(680px, 100vw)'"
    placement="right"
    @update:show="onShowChange"
  >
    <NDrawerContent closable :native-scrollbar="false" data-testid="detail-drawer">
      <template #header>
        <div class="drawer-header">
          <div class="drawer-title-row">
            <span class="drawer-title" data-testid="detail-title">{{ live?.name ?? '…' }}</span>
            <span
              v-if="live"
              class="state-tag"
              :class="`state-${live.state}`"
              data-testid="detail-state"
            >
              {{ t(`state.${live.state}`) }}
            </span>
          </div>
          <div v-if="live" class="drawer-actions">
            <NButton
              v-if="canResume(live.state)"
              size="tiny"
              secondary
              :aria-label="t('toolbar.resume')"
              data-testid="detail-resume"
              @click="resume"
            >
              <template #icon><Icon name="play" :size="13" /></template>
              {{ t('toolbar.resume') }}
            </NButton>
            <NButton
              v-else-if="canPause(live.state)"
              size="tiny"
              secondary
              :aria-label="t('toolbar.pause')"
              data-testid="detail-pause"
              @click="pause"
            >
              <template #icon><Icon name="pause" :size="13" /></template>
              {{ t('toolbar.pause') }}
            </NButton>
            <NButton
              size="tiny"
              secondary
              type="error"
              :aria-label="t('toolbar.delete')"
              data-testid="detail-delete"
              @click="askDelete"
            >
              <template #icon><Icon name="trash" :size="13" /></template>
              {{ t('toolbar.delete') }}
            </NButton>
          </div>
        </div>
      </template>

      <div v-if="torrents.detailError" class="empty error-text" data-testid="detail-error">
        {{ torrents.detailError }}
      </div>
      <div v-else-if="!live && torrents.detailLoading" class="empty" data-testid="detail-loading">
        {{ t('detail.loading') }}
      </div>
      <template v-else-if="live">
        <TabsBar v-model:active="activeTab" :tabs="tabs" />
        <div v-if="activeTab === 'overview'" class="tab-pane" role="tabpanel">
            <NDescriptions :column="1" label-placement="left" size="small" bordered>
              <NDescriptionsItem :label="t('detail.overview.name')">
                {{ live.name }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.hash')">
                <code class="mono-hash" data-testid="detail-hash">{{ live.info_hash }}</code>
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.state')">
                {{ t(`state.${live.state}`) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.progress')">
                {{ formatPercent(live.progress) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.size')">
                {{ formatBytes(live.total_bytes) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.downloaded')">
                {{ formatBytes(live.downloaded_bytes) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.downSpeed')">
                {{ formatSpeed(live.down_bps) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.upSpeed')">
                {{ formatSpeed(live.up_bps) }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.peers')">
                {{ live.peers }}
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.savePath')">
                <span data-testid="detail-out-dir">{{ detail?.out_dir ?? '—' }}</span>
              </NDescriptionsItem>
              <NDescriptionsItem :label="t('detail.overview.limits')">
                {{ limitsSummary }}
              </NDescriptionsItem>
              <NDescriptionsItem v-if="live.error" :label="t('detail.overview.error')">
                <span class="error-text">{{ live.error }}</span>
              </NDescriptionsItem>
            </NDescriptions>
        </div>

        <div v-else-if="activeTab === 'files'" class="tab-pane" role="tabpanel">
            <div v-if="!detail" class="empty">{{ t('detail.loading') }}</div>
            <div v-else-if="detail.files.length === 0" class="empty">
              {{ t('detail.files.empty') }}
            </div>
            <table v-else class="mini-table" data-testid="files-table">
              <thead>
                <tr>
                  <th>{{ t('detail.files.path') }}</th>
                  <th class="num">{{ t('detail.files.size') }}</th>
                  <th class="col-priority">{{ t('detail.files.priority') }}</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(file, index) in detail.files" :key="file.path" data-testid="file-row">
                  <td class="file-path" :title="file.path">{{ file.path }}</td>
                  <td class="num">{{ formatBytes(file.length) }}</td>
                  <td>
                    <select
                      class="prio-select"
                      :value="file.priority"
                      :disabled="savingFiles"
                      :aria-label="`${t('detail.files.priority')}: ${file.path}`"
                      data-testid="file-priority"
                      @change="onPriorityChange(index, $event)"
                    >
                      <option value="skip">{{ t('detail.files.priority.skip') }}</option>
                      <option value="normal">{{ t('detail.files.priority.normal') }}</option>
                      <option value="high">{{ t('detail.files.priority.high') }}</option>
                    </select>
                  </td>
                </tr>
              </tbody>
            </table>
        </div>

        <div v-else-if="activeTab === 'peers'" class="tab-pane" role="tabpanel">
            <div v-if="!detail" class="empty">{{ t('detail.loading') }}</div>
            <div v-else-if="detail.peer_list.length === 0" class="empty" data-testid="peers-empty">
              {{ t('detail.peers.empty') }}
            </div>
            <table v-else class="mini-table" data-testid="peers-table">
              <thead>
                <tr>
                  <th>{{ t('detail.peers.addr') }}</th>
                  <th>{{ t('detail.peers.direction') }}</th>
                  <th>{{ t('detail.peers.transport') }}</th>
                  <th>{{ t('detail.peers.encrypted') }}</th>
                  <th class="num">{{ t('detail.peers.downSpeed') }}</th>
                  <th class="num">{{ t('detail.peers.upSpeed') }}</th>
                  <th class="num">{{ t('detail.peers.downBytes') }}</th>
                  <th class="num">{{ t('detail.peers.upBytes') }}</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="peer in detail.peer_list" :key="`${peer.addr}-${peer.direction}`" data-testid="peer-row">
                  <td class="mono">{{ peer.addr }}</td>
                  <td>{{ t(`detail.peers.${peer.direction}`) }}</td>
                  <td>{{ peer.transport.toUpperCase() }}</td>
                  <td>{{ peer.encrypted ? t('detail.peers.yes') : t('detail.peers.no') }}</td>
                  <td class="num">{{ formatSpeed(peer.down_bps) }}</td>
                  <td class="num">{{ formatSpeed(peer.up_bps) }}</td>
                  <td class="num">{{ formatBytes(peer.down_bytes) }}</td>
                  <td class="num">{{ formatBytes(peer.up_bytes) }}</td>
                </tr>
              </tbody>
            </table>
        </div>

        <div v-else-if="activeTab === 'trackers'" class="tab-pane" role="tabpanel">
            <div v-if="!detail" class="empty">{{ t('detail.loading') }}</div>
            <div v-else-if="detail.trackers.length === 0" class="empty" data-testid="trackers-empty">
              {{ t('detail.trackers.empty') }}
            </div>
            <table v-else class="mini-table" data-testid="trackers-table">
              <thead>
                <tr>
                  <th class="col-tier">{{ t('detail.trackers.tier') }}</th>
                  <th>{{ t('detail.trackers.url') }}</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="tracker in detail.trackers" :key="`${tracker.tier}-${tracker.url}`" data-testid="tracker-row">
                  <td>{{ tracker.tier }}</td>
                  <td class="mono tracker-url">{{ tracker.url }}</td>
                </tr>
              </tbody>
            </table>
        </div>

        <div v-else-if="activeTab === 'limits'" class="tab-pane" role="tabpanel">
            <div class="limits-form">
              <label class="form-row">
                <span class="form-label">{{ t('detail.limits.down') }}</span>
                <div class="num-input" data-testid="detail-limit-down">
                  <NInputNumber v-model:value="downKbps" size="small" :min="0" :step="64" />
                </div>
                <span class="muted">{{ t('settings.kbps') }}</span>
              </label>
              <label class="form-row">
                <span class="form-label">{{ t('detail.limits.up') }}</span>
                <div class="num-input" data-testid="detail-limit-up">
                  <NInputNumber v-model:value="upKbps" size="small" :min="0" :step="64" />
                </div>
                <span class="muted">{{ t('settings.kbps') }}</span>
              </label>
              <div class="form-actions">
                <NButton
                  type="primary"
                  size="small"
                  :loading="savingLimits"
                  :disabled="!detail"
                  data-testid="detail-limits-save"
                  @click="saveLimits"
                >
                  {{ savingLimits ? t('detail.limits.saving') : t('detail.limits.save') }}
                </NButton>
              </div>
              <p class="muted">{{ t('detail.limits.hint') }}</p>
            </div>
        </div>
      </template>
      <div v-else class="empty" data-testid="detail-missing">{{ t('detail.notFound') }}</div>
    </NDrawerContent>
  </NDrawer>
</template>
