<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import {
  ApiError,
  getTorrent,
  updateFilePriorities,
  updateTorrentLimits,
  type FilePriority,
  type TorrentDetail,
  type TorrentSummary,
} from '../api'
import { formatBytes, formatPercent, formatSpeed, stateLabel } from '../format'

const props = defineProps<{
  torrentId: number
  summary: TorrentSummary | null
}>()

const emit = defineEmits<{
  (e: 'pause', id: number): void
  (e: 'resume', id: number): void
  (e: 'updated', detail: TorrentDetail): void
}>()

/** 详情接口返回的文件列表等静态信息（进入页面时拉取一次）。 */
const detail = ref<TorrentDetail | null>(null)
const loading = ref(true)
const notFound = ref(false)
const loadError = ref<string | null>(null)
/** 文件选择更新中（M13）。 */
const savingFiles = ref(false)
const fileError = ref<string | null>(null)
/** 每 torrent 限速（M14）：输入单位 KB/s，0 = 不单独限制。 */
const torrentDownKbps = ref(0)
const torrentUpKbps = ref(0)
const savingTorrentLimits = ref(false)
const torrentLimitsError = ref<string | null>(null)

/** 用详情接口返回的数据刷新本地详情与限速/文件输入框。 */
function applyDetail(updated: TorrentDetail): void {
  detail.value = updated
  torrentDownKbps.value = updated.max_down_bps / 1024
  torrentUpKbps.value = updated.max_up_bps / 1024
}

/** KB/s 输入 → 字节/秒（非法/负数按 0 处理）。 */
function torrentKbpsToBps(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.round(value * 1024)) : 0
}

// 实时的摘要优先来自 SSE 快照（props.summary）；快照尚未到达时退回详情接口返回的摘要。
const live = computed<TorrentSummary | null>(() => props.summary ?? detail.value)

async function load(id: number): Promise<void> {
  loading.value = true
  notFound.value = false
  loadError.value = null
  torrentLimitsError.value = null
  fileError.value = null
  try {
    applyDetail(await getTorrent(id))
  } catch (err) {
    detail.value = null
    if (err instanceof ApiError && err.code === 'not_found') {
      notFound.value = true
    } else {
      loadError.value = err instanceof ApiError ? err.message : '加载失败'
    }
  } finally {
    loading.value = false
  }
}

watch(
  () => props.torrentId,
  (id) => {
    void load(id)
  },
  { immediate: true },
)

function onPauseClick(): void {
  if (live.value) emit('pause', live.value.id)
}

function onResumeClick(): void {
  if (live.value) emit('resume', live.value.id)
}

/** 勾选/取消文件（M13）：勾选 = normal，取消 = skip；发送完整优先级列表。 */
async function toggleFile(index: number): Promise<void> {
  if (!detail.value || savingFiles.value) return
  const files = detail.value.files
  const target = files[index]
  if (!target) return
  const nextPriority: FilePriority = target.priority === 'skip' ? 'normal' : 'skip'
  const priorities: FilePriority[] = files.map((file, i) =>
    i === index ? nextPriority : file.priority,
  )
  savingFiles.value = true
  fileError.value = null
  try {
    const updated = await updateFilePriorities(props.torrentId, priorities)
    applyDetail(updated)
    emit('updated', updated)
  } catch (err) {
    fileError.value = err instanceof ApiError ? err.message : '更新文件选择失败'
  } finally {
    savingFiles.value = false
  }
}

/** 保存每 torrent 限速（M14，PATCH /limits，立即生效，不重启任务）。 */
async function saveTorrentLimits(): Promise<void> {
  if (savingTorrentLimits.value) return
  savingTorrentLimits.value = true
  torrentLimitsError.value = null
  try {
    const updated = await updateTorrentLimits(
      props.torrentId,
      torrentKbpsToBps(torrentDownKbps.value),
      torrentKbpsToBps(torrentUpKbps.value),
    )
    applyDetail(updated)
    emit('updated', updated)
  } catch (err) {
    torrentLimitsError.value = err instanceof ApiError ? err.message : '保存限速失败'
  } finally {
    savingTorrentLimits.value = false
  }
}
</script>

<template>
  <section class="panel detail">
    <a class="back" href="#/">← 返回列表</a>

    <div v-if="notFound" class="empty">该 torrent 不存在或已被移除。</div>
    <div v-else-if="loading && !live" class="empty">正在加载…</div>
    <div v-else-if="loadError && !live" class="empty error-text">{{ loadError }}</div>

    <template v-else-if="live">
      <h2 class="detail-title">
        {{ live.name }}
        <span class="badge" :class="`state-${live.state}`">{{ stateLabel(live.state) }}</span>
      </h2>
      <p class="hash" :title="live.info_hash">{{ live.info_hash }}</p>

      <div
        v-if="
          live.state === 'paused' ||
          live.state === 'queued' ||
          live.state === 'verifying' ||
          live.state === 'downloading' ||
          live.state === 'seeding'
        "
        class="detail-actions"
      >
        <button v-if="live.state === 'paused'" class="btn ghost" @click="onResumeClick">
          恢复
        </button>
        <button v-else class="btn ghost" @click="onPauseClick">暂停</button>
      </div>

      <div v-if="detail" class="limits-row">
        <span class="muted">本任务限速</span>
        <label>
          下载
          <input v-model.number="torrentDownKbps" type="number" min="0" step="any" />
          KB/s
        </label>
        <label>
          上传
          <input v-model.number="torrentUpKbps" type="number" min="0" step="any" />
          KB/s
        </label>
        <button
          class="btn ghost small"
          :disabled="savingTorrentLimits"
          @click="saveTorrentLimits"
        >
          {{ savingTorrentLimits ? '保存中…' : '保存限速' }}
        </button>
        <span class="muted">0 = 不单独限制（仅受全局限制）</span>
      </div>
      <p v-if="torrentLimitsError" class="row-error">{{ torrentLimitsError }}</p>

      <div
        class="progress big"
        role="progressbar"
        :aria-valuenow="Math.round(live.progress * 100)"
        aria-valuemin="0"
        aria-valuemax="100"
      >
        <div
          class="progress-fill"
          :class="{
            done: live.state === 'done' || live.state === 'seeding',
            failed: live.state === 'error',
          }"
          :style="{ width: formatPercent(live.progress) }"
        ></div>
      </div>

      <dl class="stats">
        <div>
          <dt>进度</dt>
          <dd>{{ formatPercent(live.progress) }}</dd>
        </div>
        <div>
          <dt>已下载 / 总量</dt>
          <dd>{{ formatBytes(live.downloaded_bytes) }} / {{ formatBytes(live.total_bytes) }}</dd>
        </div>
        <div>
          <dt>下载速率</dt>
          <dd>{{ formatSpeed(live.down_bps) }}</dd>
        </div>
        <div>
          <dt>上传速率</dt>
          <dd>{{ formatSpeed(live.up_bps) }}</dd>
        </div>
        <div>
          <dt>peer 数</dt>
          <dd>{{ live.peers }}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>{{ stateLabel(live.state) }}</dd>
        </div>
      </dl>

      <p v-if="live.error" class="row-error">错误：{{ live.error }}</p>

      <h3 class="files-title">文件{{ detail ? `（${detail.files.length}）` : '' }}</h3>
      <p v-if="fileError" class="row-error">{{ fileError }}</p>
      <div v-if="loading && !detail" class="muted">正在加载文件列表…</div>
      <ul v-else-if="detail" class="files">
        <li v-for="(file, index) in detail.files" :key="file.path">
          <label class="file-check">
            <input
              type="checkbox"
              :checked="file.priority !== 'skip'"
              :disabled="savingFiles"
              @change="toggleFile(index)"
            />
            <span class="file-path">{{ file.path }}</span>
          </label>
          <span class="file-size">{{ formatBytes(file.length) }}</span>
        </li>
      </ul>
    </template>

    <div v-else-if="loading" class="empty">正在加载…</div>
    <div v-else class="empty">torrent 不存在或已被移除。</div>
  </section>
</template>
