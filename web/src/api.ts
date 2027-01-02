// 与 `btd serve` 的 HTTP API 交互（`docs/plan.md` §3.5）：
// - 类型定义与 `fetch` 封装（统一解析 `{code, message}` 错误）；
// - SSE 订阅（`/api/v1/events`）：断线后按指数退避重连，并把连接状态回调给 UI。

import { t } from './i18n'

/** torrent 状态（与后端 `state` 字段一致）。 */
export type TorrentState =
  | 'queued'
  | 'verifying'
  | 'downloading'
  | 'paused'
  | 'done'
  | 'seeding'
  | 'error'

/** 摘要 DTO。 */
export interface TorrentSummary {
  id: number
  name: string
  info_hash: string
  state: TorrentState
  total_bytes: number
  downloaded_bytes: number
  progress: number
  down_bps: number
  up_bps: number
  peers: number
  error: string | null
}

/** 文件优先级（M13）：`skip` 不下载；`normal` 正常；`high` 优先。 */
export type FilePriority = 'skip' | 'normal' | 'high'

/** 详情中的文件条目。 */
export interface TorrentFile {
  path: string
  length: number
  priority: FilePriority
}

/** 详情中的 tracker 条目（M28）：来自 metainfo 配置的 tracker（`tier` 从 1 开始）。 */
export interface TrackerInfo {
  url: string
  tier: number
}

/** 详情中的 peer 条目（M28）：当前活跃连接与每秒采样的速率。 */
export interface PeerInfo {
  addr: string
  direction: 'inbound' | 'outbound'
  transport: 'tcp' | 'utp'
  encrypted: boolean
  down_bytes: number
  up_bytes: number
  down_bps: number
  up_bps: number
}

/** 详情 DTO：摘要 + 文件列表 + 每 torrent 限速（M14）+ 保存路径/trackers/peers（M28）。 */
export interface TorrentDetail extends TorrentSummary {
  files: TorrentFile[]
  /** 每 torrent 下载限速（字节/秒；0 = 不单独限制）。 */
  max_down_bps: number
  /** 每 torrent 上传限速（字节/秒；0 = 不单独限制）。 */
  max_up_bps: number
  /** 保存路径（默认下载目录；M28）。 */
  out_dir: string
  /** 配置的 tracker 列表（M28；无实时 announce 状态）。 */
  trackers: TrackerInfo[]
  /** 当前活跃 peer 连接（M28；Session 每秒采样刷新；与摘要的 `peers`（连接数）区分，避免重名）。 */
  peer_list: PeerInfo[]
}

/** 各状态 torrent 数量（全局传输统计；M28 适配新版传输总览）。 */
export interface TorrentCounts {
  all: number
  queued: number
  verifying: number
  downloading: number
  paused: number
  done: number
  seeding: number
  error: number
}

/** 全局传输统计（`GET /api/v1/transfer` 与 SSE `transfer` 事件；M28 适配新版传输总览）。 */
export interface TransferInfo {
  /** 全局下载速率（字节/秒）。 */
  down_bps: number
  /** 全局上传速率（字节/秒）。 */
  up_bps: number
  /** 已连接 peer 数（暂停任务计 0）。 */
  connections: number
  /** 累计已下载字节（全部 torrent 之和）。 */
  downloaded_bytes: number
  /** 累计已上传字节（全部 torrent 之和）。 */
  uploaded_bytes: number
  /** 各状态数量。 */
  counts: TorrentCounts
  /** 全局下载限速（字节/秒；0 = 不限）。 */
  max_down_bps: number
  /** 全局上传限速（字节/秒；0 = 不限）。 */
  max_up_bps: number
  /** 最大同时下载任务数（0 = 不限）。 */
  max_active_downloads: number
  /** 最大同时做种任务数（0 = 不限）。 */
  max_active_seeds: number
}

/** `GET /api/v1/session` 响应。 */
export interface SessionInfo {
  version: string
  default_out_dir: string
  /** 全局下载限速（字节/秒；0 = 不限）。 */
  max_down_bps: number
  /** 全局上传限速（字节/秒；0 = 不限）。 */
  max_up_bps: number
  /** 最大同时下载任务数（0 = 不限；M15）。 */
  max_active_downloads: number
  /** 最大同时做种任务数（0 = 不限；M15）。 */
  max_active_seeds: number
}

/** API 错误（后端统一 `{code, message}` JSON，或网络错误）。 */
export class ApiError extends Error {
  readonly code: string | null

  constructor(message: string, code: string | null = null) {
    super(message)
    this.name = 'ApiError'
    this.code = code
  }
}

/** localStorage 中的访问令牌键（M29）。 */
const TOKEN_KEY = 'shoals.token'

/**
 * 初始化访问令牌（M29）：若 URL 带 `?token=`（浏览器首次打开启用鉴权的远程服务），
 * 保存到 localStorage 并用 `history.replaceState` 从地址栏移除（避免令牌留在历史记录）。
 * 在应用挂载前调用一次（`main.ts`）。
 */
export function initAuth(): void {
  const params = new URLSearchParams(window.location.search)
  const token = params.get('token')
  if (!token) return
  try {
    localStorage.setItem(TOKEN_KEY, token)
  } catch {
    // 存储不可用：无法持久化；当前页面加载已由服务端下发的 Cookie 放行。
  }
  params.delete('token')
  const query = params.toString()
  const cleaned = `${window.location.pathname}${query ? `?${query}` : ''}${window.location.hash}`
  window.history.replaceState(null, '', cleaned)
}

/** 当前保存的访问令牌（无令牌模式返回 null）。 */
function authToken(): string | null {
  try {
    return localStorage.getItem(TOKEN_KEY)
  } catch {
    return null
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

async function toApiError(response: Response): Promise<ApiError> {
  try {
    const body: unknown = await response.json()
    if (isRecord(body) && body.code === 'unauthorized') {
      return new ApiError(t('auth.unauthorized'), 'unauthorized')
    }
    if (isRecord(body) && typeof body.message === 'string') {
      return new ApiError(body.message, typeof body.code === 'string' ? body.code : null)
    }
  } catch {
    // 响应体不是 JSON：回退到状态码提示
  }
  return new ApiError(`请求失败（HTTP ${response.status}）`)
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  // M29：启用访问令牌时为每个 API 请求附加 Authorization: Bearer。
  const headers = new Headers(init?.headers)
  const token = authToken()
  if (token && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${token}`)
  }
  let response: Response
  try {
    response = await fetch(path, { ...init, headers })
  } catch (err) {
    throw new ApiError(err instanceof Error ? `网络错误：${err.message}` : '网络错误')
  }
  if (!response.ok) {
    throw await toApiError(response)
  }
  if (response.status === 204) {
    return undefined as T
  }
  return (await response.json()) as T
}

/** 查询会话信息（版本、默认下载目录）。 */
export function getSession(): Promise<SessionInfo> {
  return request<SessionInfo>('/api/v1/session')
}

/** 查询全局传输统计（M28 适配：全局速度、连接数、状态计数与限速/队列上限）。 */
export function getTransfer(): Promise<TransferInfo> {
  return request<TransferInfo>('/api/v1/transfer')
}

/** 获取全部 torrent 摘要（也用于 SSE 断线期间的轮询回退）。 */
export function listTorrents(): Promise<TorrentSummary[]> {
  return request<TorrentSummary[]>('/api/v1/torrents')
}

/** 获取单个 torrent 详情（含文件列表）。 */
export function getTorrent(id: number): Promise<TorrentDetail> {
  return request<TorrentDetail>(`/api/v1/torrents/${id}`)
}

/** 上传一个 `.torrent` 文件（multipart 字段名 `file`）。 */
export function addTorrent(file: File): Promise<TorrentSummary> {
  const form = new FormData()
  form.append('file', file, file.name)
  return request<TorrentSummary>('/api/v1/torrents', { method: 'POST', body: form })
}

/**
 * 通过链接添加 torrent（M28 适配：`magnet:` 磁力链接或 `http(s)://` `.torrent` 链接）。
 *
 * 后端解析磁力元数据（最长约 30 s）或下载 `.torrent`（最长约 20 s），因此该请求可能较慢；
 * 失败时返回 `invalid_request` / `metadata_failed` / `torrent_fetch_failed` / `invalid_torrent` 等错误码。
 */
export function addTorrentLink(link: string): Promise<TorrentSummary> {
  return request<TorrentSummary>('/api/v1/torrents', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ link }),
  })
}

/** 删除 torrent；`deleteFiles` 为 true 时同时删除已下载文件。 */
export async function deleteTorrent(id: number, deleteFiles: boolean): Promise<void> {
  const query = deleteFiles ? 'true' : 'false'
  await request<void>(`/api/v1/torrents/${id}?delete_files=${query}`, { method: 'DELETE' })
}

/** 暂停 torrent；返回更新后的详情（对已暂停的重复调用幂等）。 */
export function pauseTorrent(id: number): Promise<TorrentDetail> {
  return request<TorrentDetail>(`/api/v1/torrents/${id}/pause`, { method: 'POST' })
}

/** 恢复已暂停的 torrent；返回更新后的详情（重新启动并重校验）。 */
export function resumeTorrent(id: number): Promise<TorrentDetail> {
  return request<TorrentDetail>(`/api/v1/torrents/${id}/resume`, { method: 'POST' })
}

/** 更新文件选择/优先级（M13）；返回更新后的详情。 */
export function updateFilePriorities(
  id: number,
  priorities: FilePriority[],
): Promise<TorrentDetail> {
  return request<TorrentDetail>(`/api/v1/torrents/${id}/files`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ priorities }),
  })
}

/** `PATCH /api/v1/session` 的可选字段（M14/M15）：未给出的字段保持不变。 */
export interface SessionSettingsPatch {
  max_down_bps?: number
  max_up_bps?: number
  max_active_downloads?: number
  max_active_seeds?: number
}

/** 更新会话设置（全局限速与队列并发上限）；返回更新后的会话信息。 */
export function updateSessionSettings(patch: SessionSettingsPatch): Promise<SessionInfo> {
  return request<SessionInfo>('/api/v1/session', {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(patch),
  })
}

/** 更新每 torrent 限速（M14；字节/秒，0 = 不单独限制）；返回更新后的详情。 */
export function updateTorrentLimits(
  id: number,
  maxDownBps: number,
  maxUpBps: number,
): Promise<TorrentDetail> {
  return request<TorrentDetail>(`/api/v1/torrents/${id}/limits`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ max_down_bps: maxDownBps, max_up_bps: maxUpBps }),
  })
}

/** SSE 连接状态。 */
export type ConnectionState = 'connecting' | 'connected' | 'disconnected'

/** SSE 事件回调。 */
export interface EventHandlers {
  /** 1 Hz 全部摘要快照。 */
  onSnapshot(torrents: TorrentSummary[]): void
  /** 1 Hz 全局传输统计（`transfer` 事件；M28 适配传输总览）。 */
  onTransfer(transfer: TransferInfo): void
  /** 新添加的 torrent。 */
  onAdded(torrent: TorrentSummary): void
  /** 下载完成。 */
  onCompleted(torrent: TorrentSummary): void
  /** 下载失败或出错。 */
  onError(torrent: TorrentSummary): void
  /** torrent 被移除。 */
  onRemoved(id: number): void
  /** torrent 已暂停。 */
  onPaused(torrent: TorrentSummary): void
  /** 已暂停的 torrent 恢复运行。 */
  onResumed(torrent: TorrentSummary): void
  /** 连接状态变化（用于断线提示与轮询回退）。 */
  onConnection(state: ConnectionState): void
}

function parseJson(data: unknown): unknown {
  if (typeof data !== 'string') return null
  try {
    return JSON.parse(data) as unknown
  } catch {
    return null
  }
}

function asSummary(value: unknown): TorrentSummary | null {
  if (!isRecord(value)) return null
  if (typeof value.id !== 'number' || typeof value.name !== 'string') return null
  return value as unknown as TorrentSummary
}

/**
 * 订阅 `/api/v1/events`。
 *
 * EventSource 的自动重连被关闭；连接出错后按指数退避重连（1s、2s、4s… 上限 15s），
 * 重连成功后退避计数清零。返回取消函数。
 */
export function subscribeEvents(handlers: EventHandlers): () => void {
  let source: EventSource | null = null
  let retryTimer: number | null = null
  let attempt = 0
  let closed = false

  const scheduleReconnect = () => {
    if (closed) return
    handlers.onConnection('disconnected')
    const delay = Math.min(1000 * 2 ** attempt, 15000)
    attempt += 1
    if (retryTimer !== null) window.clearTimeout(retryTimer)
    retryTimer = window.setTimeout(connect, delay)
  }

  const connect = () => {
    if (closed) return
    source?.close()
    // M29：EventSource 无法自定义请求头，启用访问令牌时用 ?token= 查询参数携带。
    const token = authToken()
    const es = new EventSource(
      token ? `/api/v1/events?token=${encodeURIComponent(token)}` : '/api/v1/events',
    )
    source = es
    es.onopen = () => {
      attempt = 0
      handlers.onConnection('connected')
    }
    es.onerror = () => {
      es.close()
      if (source === es) source = null
      scheduleReconnect()
    }
    // 注意：服务端的命名事件 `error` 会与 EventSource 的原生连接错误共用 'error' 事件名，
    // 非 MessageEvent（没有字符串 data）会被 parseJson 忽略，不会误当成 torrent 错误。
    es.addEventListener('snapshot', (event) => {
      const data = parseJson((event as MessageEvent).data)
      if (Array.isArray(data)) {
        const list = data
          .map(asSummary)
          .filter((item): item is TorrentSummary => item !== null)
        handlers.onSnapshot(list)
      }
    })
    es.addEventListener('transfer', (event) => {
      const data = parseJson((event as MessageEvent).data)
      if (isRecord(data) && typeof data.down_bps === 'number' && isRecord(data.counts)) {
        handlers.onTransfer(data as unknown as TransferInfo)
      }
    })
    es.addEventListener('added', (event) => {
      const torrent = asSummary(parseJson((event as MessageEvent).data))
      if (torrent) handlers.onAdded(torrent)
    })
    es.addEventListener('completed', (event) => {
      const torrent = asSummary(parseJson((event as MessageEvent).data))
      if (torrent) handlers.onCompleted(torrent)
    })
    es.addEventListener('error', (event) => {
      const torrent = asSummary(parseJson((event as MessageEvent).data))
      if (torrent) handlers.onError(torrent)
    })
    es.addEventListener('removed', (event) => {
      const data = parseJson((event as MessageEvent).data)
      if (isRecord(data) && typeof data.id === 'number') {
        handlers.onRemoved(data.id)
      }
    })
    es.addEventListener('paused', (event) => {
      const torrent = asSummary(parseJson((event as MessageEvent).data))
      if (torrent) handlers.onPaused(torrent)
    })
    es.addEventListener('resumed', (event) => {
      const torrent = asSummary(parseJson((event as MessageEvent).data))
      if (torrent) handlers.onResumed(torrent)
    })
  }

  handlers.onConnection('connecting')
  connect()

  return () => {
    closed = true
    if (retryTimer !== null) window.clearTimeout(retryTimer)
    source?.close()
    source = null
  }
}
