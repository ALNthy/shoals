// torrent 列表与详情 store（M28，Pinia）：
// - 全部摘要由 SSE 1 Hz 快照 + 即时事件维护；断线时按 1 s 轮询回退，重连后停止轮询并拉取全量；
// - 搜索（名称/info_hash）、状态筛选、列头排序、多选集合；
// - 单条与批量操作（添加/暂停/恢复/删除、文件优先级、每 torrent 限速）；
// - 详情抽屉数据：打开时每 1 s 刷新（含 peers 速率），修改优先级/限速后原地更新。

import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import {
  addTorrent,
  addTorrentLink,
  ApiError,
  deleteTorrent,
  getTorrent,
  getTransfer,
  listTorrents,
  pauseTorrent,
  resumeTorrent,
  subscribeEvents,
  updateFilePriorities,
  updateTorrentLimits,
  type ConnectionState,
  type FilePriority,
  type TorrentDetail,
  type TorrentState,
  type TorrentSummary,
  type TransferInfo,
} from '../api'
import { t } from '../i18n'
import { useUiStore } from './ui'

/** 状态筛选：`all` 或某个具体状态。 */
export type StatusFilter = 'all' | TorrentState

/** 列表排序键（`added` 为默认：按添加顺序的 id 升序）。 */
export type SortKey =
  | 'added'
  | 'name'
  | 'size'
  | 'progress'
  | 'state'
  | 'peers'
  | 'down'
  | 'up'
  | 'downloaded'

/** 排序方向。 */
export type SortOrder = 'asc' | 'desc'

/** 状态排序权重（按 qbt 习惯：活动任务在前，出错在后）。 */
const STATE_ORDER: Record<TorrentState, number> = {
  downloading: 1,
  verifying: 2,
  queued: 3,
  seeding: 4,
  done: 5,
  paused: 6,
  error: 7,
}

/** 把错误对象转为可展示文本（后端 `ApiError` 用其 message，否则用回退文案）。 */
function errorText(err: unknown, fallback: string): string {
  return err instanceof ApiError ? err.message : fallback
}

/** 从详情 DTO 中提取摘要字段（用于更新列表/抽屉的实时摘要）。 */
function summaryFrom(detail: TorrentDetail): TorrentSummary {
  return {
    id: detail.id,
    name: detail.name,
    info_hash: detail.info_hash,
    state: detail.state,
    total_bytes: detail.total_bytes,
    downloaded_bytes: detail.downloaded_bytes,
    progress: detail.progress,
    down_bps: detail.down_bps,
    up_bps: detail.up_bps,
    peers: detail.peers,
    error: detail.error,
  }
}

export const useTorrentsStore = defineStore('torrents', () => {
  /** 全部 torrent 摘要（按 id 索引；SSE 快照/事件/上传/轮询共同维护）。 */
  const torrents = ref<Map<number, TorrentSummary>>(new Map())
  /** SSE 连接状态。 */
  const connection = ref<ConnectionState>('connecting')
  /** 首次加载中（显示加载态）。 */
  const loading = ref(true)

  /** 搜索框内容（名称 / info_hash 大小写不敏感匹配）。 */
  const search = ref('')
  /** 左侧状态筛选。 */
  const statusFilter = ref<StatusFilter>('all')
  /** 当前排序键与方向。 */
  const sortKey = ref<SortKey>('added')
  const sortOrder = ref<SortOrder>('asc')
  /** 多选集合（工具栏批量操作使用）。 */
  const selectedIds = ref<Set<number>>(new Set())

  /** 全局传输统计（`/api/v1/transfer` 与 SSE `transfer` 事件；M28 适配传输总览）。 */
  const transfer = ref<TransferInfo | null>(null)

  /** 详情抽屉数据（null 表示未加载/已关闭）。 */
  const detail = ref<TorrentDetail | null>(null)
  /** 详情是否正在首次加载。 */
  const detailLoading = ref(false)
  /** 详情加载错误（如 not_found 的中文提示）。 */
  const detailError = ref<string | null>(null)

  let unsubscribe: (() => void) | null = null
  let pollTimer: number | null = null
  let detailTimer: number | null = null
  let detailRequestSeq = 0

  /** 全部摘要（按状态筛选前的完整列表）。 */
  const all = computed<TorrentSummary[]>(() => [...torrents.value.values()])

  /** 各状态计数（含 `all`），供侧栏筛选与工具栏展示。 */
  const counts = computed<Record<StatusFilter, number>>(() => {
    const result: Record<StatusFilter, number> = {
      all: 0,
      queued: 0,
      verifying: 0,
      downloading: 0,
      paused: 0,
      done: 0,
      seeding: 0,
      error: 0,
    }
    for (const item of torrents.value.values()) {
      result.all += 1
      result[item.state] += 1
    }
    return result
  })

  /** 按搜索/状态筛选并排序后的可见列表。 */
  const visible = computed<TorrentSummary[]>(() => {
    const needle = search.value.trim().toLowerCase()
    const filtered = [...torrents.value.values()].filter((item) => {
      if (statusFilter.value !== 'all' && item.state !== statusFilter.value) return false
      if (!needle) return true
      return (
        item.name.toLowerCase().includes(needle) || item.info_hash.toLowerCase().includes(needle)
      )
    })
    const direction = sortOrder.value === 'asc' ? 1 : -1
    return filtered.sort((a, b) => {
      let cmp = 0
      switch (sortKey.value) {
        case 'name':
          cmp = a.name.localeCompare(b.name, undefined, { numeric: true, sensitivity: 'base' })
          break
        case 'size':
          cmp = a.total_bytes - b.total_bytes
          break
        case 'progress':
          cmp = a.progress - b.progress
          break
        case 'state':
          cmp = STATE_ORDER[a.state] - STATE_ORDER[b.state]
          break
        case 'peers':
          cmp = a.peers - b.peers
          break
        case 'down':
          cmp = a.down_bps - b.down_bps
          break
        case 'up':
          cmp = a.up_bps - b.up_bps
          break
        case 'downloaded':
          cmp = a.downloaded_bytes - b.downloaded_bytes
          break
        default:
          cmp = a.id - b.id
      }
      if (cmp === 0) cmp = a.id - b.id
      return cmp * direction
    })
  })

  /** 当前可见列表是否全部选中。 */
  const allVisibleSelected = computed(
    () => visible.value.length > 0 && visible.value.every((item) => selectedIds.value.has(item.id)),
  )

  /** 当前可见列表是否部分选中（全选框半选态）。 */
  const someVisibleSelected = computed(
    () =>
      !allVisibleSelected.value &&
      visible.value.some((item) => selectedIds.value.has(item.id)),
  )

  /** 按 id 取摘要（详情抽屉优先使用 SSE 实时摘要）。 */
  function summaryOf(id: number): TorrentSummary | null {
    return torrents.value.get(id) ?? null
  }

  function upsert(summary: TorrentSummary): void {
    torrents.value.set(summary.id, summary)
  }

  /** 删除已不存在的 id 的选中状态。 */
  function pruneSelection(): void {
    for (const id of [...selectedIds.value]) {
      if (!torrents.value.has(id)) selectedIds.value.delete(id)
    }
  }

  /** 用列表数据整体同步本地 map（移除已不存在的 id）。 */
  function replaceAll(list: TorrentSummary[]): void {
    const ids = new Set(list.map((item) => item.id))
    for (const id of [...torrents.value.keys()]) {
      if (!ids.has(id)) torrents.value.delete(id)
    }
    for (const item of list) torrents.value.set(item.id, item)
    pruneSelection()
  }

  /** 拉取列表与全局传输统计（初始加载与断线轮询回退共用；失败时静默，等待 SSE 重连）。 */
  async function refresh(): Promise<void> {
    try {
      const [list, info] = await Promise.all([
        listTorrents(),
        getTransfer().catch(() => null),
      ])
      replaceAll(list)
      if (info) transfer.value = info
    } catch {
      // 后端暂不可用：保留现有状态，UI 由连接状态提示
    }
  }

  function startPolling(): void {
    if (pollTimer !== null) return
    pollTimer = window.setInterval(() => {
      void refresh()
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
      void refresh()
    } else {
      // connecting / disconnected：轮询回退，保证界面仍能刷新。
      startPolling()
    }
  }

  /** 开始订阅 SSE 事件并拉取初始列表（幂等）。 */
  function start(): void {
    if (unsubscribe !== null) return
    unsubscribe = subscribeEvents({
      onSnapshot: replaceAll,
      onTransfer: (info) => {
        transfer.value = info
      },
      onAdded: upsert,
      onCompleted: upsert,
      onError: upsert,
      onRemoved: (id) => {
        torrents.value.delete(id)
        selectedIds.value.delete(id)
        if (detail.value?.id === id) detail.value = null
      },
      onPaused: upsert,
      onResumed: upsert,
      onConnection: handleConnection,
    })
    void refresh().finally(() => {
      loading.value = false
    })
  }

  /** 停止订阅与所有定时器（组件卸载时调用）。 */
  function stop(): void {
    unsubscribe?.()
    unsubscribe = null
    stopPolling()
    stopDetailPolling()
  }

  // ---------- 列表操作 ----------

  /**
   * 上传若干文件（只接受 `.torrent`，逐个上传）；返回失败信息列表（成功项由事件/列表更新）。
   */
  async function addFiles(files: File[]): Promise<string[]> {
    const errors: string[] = []
    if (files.length === 0) return errors
    const torrentFiles = files.filter((file) => file.name.toLowerCase().endsWith('.torrent'))
    if (torrentFiles.length === 0) {
      errors.push(t('upload.onlyTorrent'))
      return errors
    }
    for (const file of torrentFiles) {
      try {
        upsert(await addTorrent(file))
      } catch (err) {
        errors.push(`${file.name}：${errorText(err, t('upload.failed'))}`)
      }
    }
    return errors
  }

  /** 通过链接（magnet: 或 http(s):// .torrent）添加 torrent；成功返回摘要并合并到列表。 */
  async function addLink(link: string): Promise<TorrentSummary> {
    const trimmed = link.trim()
    if (!trimmed) throw new ApiError(t('add.linkEmpty'))
    const summary = await addTorrentLink(trimmed)
    upsert(summary)
    return summary
  }

  /** 批量暂停（逐项串行调用单条 API）；返回失败信息列表。 */
  async function pause(ids: number[]): Promise<string[]> {
    const errors: string[] = []
    for (const id of ids) {
      try {
        upsert(await pauseTorrent(id))
      } catch (err) {
        errors.push(errorText(err, t('action.pauseFailed')))
      }
    }
    return errors
  }

  /** 批量恢复（逐项串行调用单条 API）；返回失败信息列表。 */
  async function resume(ids: number[]): Promise<string[]> {
    const errors: string[] = []
    for (const id of ids) {
      try {
        upsert(await resumeTorrent(id))
      } catch (err) {
        errors.push(errorText(err, t('action.resumeFailed')))
      }
    }
    return errors
  }

  /** 批量删除（逐项串行调用单条 API），返回失败信息列表与成功删除的数量。 */
  async function remove(
    ids: number[],
    deleteFiles: boolean,
  ): Promise<{ errors: string[]; removed: number }> {
    const ui = useUiStore()
    const errors: string[] = []
    let removed = 0
    for (const id of ids) {
      try {
        await deleteTorrent(id, deleteFiles)
        torrents.value.delete(id)
        selectedIds.value.delete(id)
        if (detail.value?.id === id) detail.value = null
        if (ui.detailId === id) ui.openDetail(null)
        removed += 1
      } catch (err) {
        errors.push(errorText(err, t('delete.failed')))
      }
    }
    pruneSelection()
    return { errors, removed }
  }

  /** 更新文件优先级（PATCH files）；更新详情与摘要。 */
  async function updatePriorities(id: number, priorities: FilePriority[]): Promise<TorrentDetail> {
    const updated = await updateFilePriorities(id, priorities)
    if (detail.value?.id === id) detail.value = updated
    upsert(summaryFrom(updated))
    return updated
  }

  /** 更新每 torrent 限速（PATCH limits）；更新详情与摘要。 */
  async function updateLimits(id: number, downBps: number, upBps: number): Promise<TorrentDetail> {
    const updated = await updateTorrentLimits(id, downBps, upBps)
    if (detail.value?.id === id) detail.value = updated
    upsert(summaryFrom(updated))
    return updated
  }

  // ---------- 筛选 / 排序 / 多选 ----------

  /** 切换状态筛选（再次点击同一项回到全部）。 */
  function setStatusFilter(filter: StatusFilter): void {
    statusFilter.value = filter
  }

  /**
   * 点击列头排序：同一列在升降序间切换，换列时从升序开始。
   * `name` 列首次点击为升序；数值/状态列同样从升序开始（再点切换降序）。
   */
  function toggleSort(key: SortKey): void {
    if (sortKey.value === key) {
      sortOrder.value = sortOrder.value === 'asc' ? 'desc' : 'asc'
    } else {
      sortKey.value = key
      sortOrder.value = 'asc'
    }
  }

  /** 勾选/取消单行。 */
  function toggleSelect(id: number): void {
    if (selectedIds.value.has(id)) {
      selectedIds.value.delete(id)
    } else {
      selectedIds.value.add(id)
    }
  }

  /** 设置单行选中状态。 */
  function setSelected(id: number, checked: boolean): void {
    if (checked) selectedIds.value.add(id)
    else selectedIds.value.delete(id)
  }

  /** 全选/取消全选当前可见列表。 */
  function selectAllVisible(checked: boolean): void {
    for (const item of visible.value) {
      if (checked) selectedIds.value.add(item.id)
      else selectedIds.value.delete(item.id)
    }
  }

  /** 清空多选。 */
  function clearSelection(): void {
    selectedIds.value.clear()
  }

  // ---------- 详情 ----------

  /** 加载详情（`silent` 为定时刷新：不切换 loading 态、失败时保留旧数据）。 */
  async function loadDetail(id: number, silent = false): Promise<void> {
    const seq = ++detailRequestSeq
    if (!silent) {
      detailLoading.value = true
      detailError.value = null
    }
    try {
      const fetched = await getTorrent(id)
      if (seq !== detailRequestSeq) return
      if (fetched.id !== id) return
      detail.value = fetched
      detailError.value = null
      if (!silent) upsert(summaryFrom(fetched))
    } catch (err) {
      if (seq !== detailRequestSeq) return
      if (!silent) {
        detail.value = null
        detailError.value =
          err instanceof ApiError && err.code === 'not_found'
            ? t('detail.notFound')
            : errorText(err, t('detail.loadFailed'))
      }
    } finally {
      if (!silent && seq === detailRequestSeq) detailLoading.value = false
    }
  }

  /** 开始每 1 s 刷新当前详情（抽屉打开期间）。 */
  function startDetailPolling(id: number): void {
    stopDetailPolling()
    detailTimer = window.setInterval(() => {
      if (!document.hidden) void loadDetail(id, true)
    }, 1000)
  }

  /** 停止详情刷新。 */
  function stopDetailPolling(): void {
    if (detailTimer !== null) {
      window.clearInterval(detailTimer)
      detailTimer = null
    }
  }

  return {
    torrents,
    all,
    visible,
    counts,
    connection,
    loading,
    search,
    statusFilter,
    sortKey,
    sortOrder,
    selectedIds,
    allVisibleSelected,
    someVisibleSelected,
    transfer,
    detail,
    detailLoading,
    detailError,
    summaryOf,
    start,
    stop,
    refresh,
    addFiles,
    addLink,
    pause,
    resume,
    remove,
    updatePriorities,
    updateLimits,
    setStatusFilter,
    toggleSort,
    toggleSelect,
    setSelected,
    selectAllVisible,
    clearSelection,
    loadDetail,
    startDetailPolling,
    stopDetailPolling,
  }
})
