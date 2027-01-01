<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import {
  addTorrent,
  ApiError,
  deleteTorrent,
  listTorrents,
  pauseTorrent,
  resumeTorrent,
  subscribeEvents,
  type ConnectionState,
  type TorrentSummary,
} from './api'
import TorrentDetail from './components/TorrentDetail.vue'
import TorrentList from './components/TorrentList.vue'

/** 全部 torrent 摘要（按 id 索引；snapshot/事件/上传/轮询共同维护）。 */
const torrents = reactive(new Map<number, TorrentSummary>())
const connection = ref<ConnectionState>('connecting')
const loading = ref(true)
const errorBanner = ref<string | null>(null)
const uploading = ref(false)
const dragging = ref(false)
/** 当前详情页的 torrent id（由 hash 路由 `#/torrent/<id>` 决定；null 表示列表页）。 */
const routeId = ref<number | null>(readRouteId())
const fileInput = ref<HTMLInputElement | null>(null)

let unsubscribe: (() => void) | null = null
let pollTimer: number | null = null

const sortedTorrents = computed<TorrentSummary[]>(() =>
  [...torrents.values()].sort((a, b) => a.id - b.id),
)
const selected = computed<TorrentSummary | null>(() =>
  routeId.value === null ? null : (torrents.get(routeId.value) ?? null),
)

/** 从 location.hash 解析详情页 id（`#/torrent/12`）。 */
function readRouteId(): number | null {
  const match = /^#\/torrent\/(\d+)$/.exec(window.location.hash)
  return match ? Number(match[1]) : null
}

function onHashChange(): void {
  routeId.value = readRouteId()
}

function upsert(summary: TorrentSummary): void {
  torrents.set(summary.id, summary)
}

/** 用列表数据整体同步本地 map（移除已不存在的 id）。 */
function replaceAll(list: TorrentSummary[]): void {
  const ids = new Set(list.map((item) => item.id))
  for (const id of [...torrents.keys()]) {
    if (!ids.has(id)) torrents.delete(id)
  }
  for (const item of list) torrents.set(item.id, item)
}

/** 拉取列表（初始加载与断线轮询回退共用；失败时静默，等待 SSE 重连）。 */
async function refreshList(): Promise<void> {
  try {
    replaceAll(await listTorrents())
  } catch {
    // 后端暂不可用：保留现有状态，UI 由连接状态横幅提示
  }
}

function startPolling(): void {
  if (pollTimer !== null) return
  pollTimer = window.setInterval(() => {
    void refreshList()
  }, 1000)
}

function stopPolling(): void {
  if (pollTimer !== null) {
    window.clearInterval(pollTimer)
    pollTimer = null
  }
}

function handleConnection(state: ConnectionState): void {
  connection.value = state
  if (state === 'connected') {
    // 重连成功：停止轮询并拉一次全量列表补齐断线期间的变更。
    stopPolling()
    void refreshList()
  } else {
    // connecting / disconnected：轮询回退，保证界面仍能刷新。
    startPolling()
  }
}

/** 上传若干文件：只接受 `.torrent`；逐个上传并合并返回的摘要。 */
async function uploadFiles(files: File[]): Promise<void> {
  if (files.length === 0) return
  const torrentFiles = files.filter((file) => file.name.toLowerCase().endsWith('.torrent'))
  if (torrentFiles.length === 0) {
    errorBanner.value = '请选择或拖入 .torrent 文件'
    return
  }
  uploading.value = true
  errorBanner.value = null
  const failures: string[] = []
  for (const file of torrentFiles) {
    try {
      upsert(await addTorrent(file))
    } catch (err) {
      const message = err instanceof ApiError ? err.message : '上传失败'
      failures.push(`${file.name}：${message}`)
    }
  }
  uploading.value = false
  if (failures.length > 0) errorBanner.value = failures.join('；')
}

function chooseFile(): void {
  fileInput.value?.click()
}

function onFileChosen(event: Event): void {
  const input = event.target as HTMLInputElement
  const files = input.files ? [...input.files] : []
  input.value = ''
  void uploadFiles(files)
}

function onDragOver(event: DragEvent): void {
  event.preventDefault()
  dragging.value = true
}

function onDragLeave(event: DragEvent): void {
  // 在子元素之间移动时会触发 dragleave：仅当真正离开容器时才取消高亮。
  const current = event.currentTarget as HTMLElement | null
  if (current && event.relatedTarget instanceof Node && current.contains(event.relatedTarget)) {
    return
  }
  dragging.value = false
}

function onDrop(event: DragEvent): void {
  event.preventDefault()
  dragging.value = false
  const files = event.dataTransfer?.files ? [...event.dataTransfer.files] : []
  void uploadFiles(files)
}

/** 删除 torrent（由列表页的确认流程触发）。 */
async function handleDelete(id: number, deleteFiles: boolean): Promise<void> {
  errorBanner.value = null
  try {
    await deleteTorrent(id, deleteFiles)
    torrents.delete(id)
    if (routeId.value === id) window.location.hash = '#/'
  } catch (err) {
    errorBanner.value = err instanceof ApiError ? err.message : '删除失败'
  }
}

/** 暂停 torrent。 */
async function handlePause(id: number): Promise<void> {
  errorBanner.value = null
  try {
    upsert(await pauseTorrent(id))
  } catch (err) {
    errorBanner.value = err instanceof ApiError ? err.message : '暂停失败'
  }
}

/** 恢复已暂停的 torrent。 */
async function handleResume(id: number): Promise<void> {
  errorBanner.value = null
  try {
    upsert(await resumeTorrent(id))
  } catch (err) {
    errorBanner.value = err instanceof ApiError ? err.message : '恢复失败'
  }
}

onMounted(() => {
  window.addEventListener('hashchange', onHashChange)
  unsubscribe = subscribeEvents({
    onSnapshot: replaceAll,
    onAdded: upsert,
    onCompleted: upsert,
    onError: upsert,
    onRemoved: (id) => {
      torrents.delete(id)
      if (routeId.value === id) window.location.hash = '#/'
    },
    onPaused: upsert,
    onResumed: upsert,
    onConnection: handleConnection,
  })
  void refreshList().finally(() => {
    loading.value = false
  })
})

onBeforeUnmount(() => {
  window.removeEventListener('hashchange', onHashChange)
  unsubscribe?.()
  stopPolling()
})
</script>

<template>
  <div class="app" @dragover="onDragOver" @dragleave="onDragLeave" @drop="onDrop">
    <header class="app-header">
      <a class="brand" href="#/">shoals</a>
      <span class="brand-sub">BitTorrent 下载器</span>
      <div class="header-actions">
        <span v-if="connection !== 'connected'" class="conn conn-off">
          {{ connection === 'connecting' ? '正在连接后端…' : '连接已断开，正在重连…' }}
        </span>
        <button class="btn primary" :disabled="uploading" @click="chooseFile">
          {{ uploading ? '上传中…' : '添加 Torrent' }}
        </button>
        <input
          ref="fileInput"
          class="file-input"
          type="file"
          accept=".torrent,application/x-bittorrent"
          multiple
          @change="onFileChosen"
        />
      </div>
    </header>

    <div v-if="connection === 'disconnected'" class="banner warn">
      与后端的连接已断开，正在自动重连（期间使用轮询刷新）…
    </div>
    <div v-if="errorBanner" class="banner error">
      <span>{{ errorBanner }}</span>
      <button class="btn ghost small" @click="errorBanner = null">关闭</button>
    </div>

    <main class="content">
      <TorrentDetail
        v-if="routeId !== null"
        :torrent-id="routeId"
        :summary="selected"
        @pause="handlePause"
        @resume="handleResume"
        @updated="upsert"
      />
      <TorrentList
        v-else
        :torrents="sortedTorrents"
        :loading="loading"
        @request-add="chooseFile"
        @delete="handleDelete"
        @pause="handlePause"
        @resume="handleResume"
      />
    </main>

    <div v-if="dragging" class="drop-overlay">
      <div class="drop-box">松开鼠标上传 .torrent 文件</div>
    </div>
  </div>
</template>
