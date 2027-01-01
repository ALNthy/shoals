<script setup lang="ts">
import { ref } from 'vue'
import type { TorrentSummary } from '../api'
import { formatBytes, formatPercent, formatSpeed, stateLabel } from '../format'

defineProps<{
  torrents: TorrentSummary[]
  loading: boolean
}>()

const emit = defineEmits<{
  (e: 'request-add'): void
  (e: 'delete', id: number, deleteFiles: boolean): void
  (e: 'pause', id: number): void
  (e: 'resume', id: number): void
}>()

/** 正在确认删除的 torrent id（null 表示没有确认框）。 */
const confirmingId = ref<number | null>(null)
/** 确认删除时是否同时删除已下载文件（默认不删）。 */
const deleteFiles = ref(false)

function askDelete(id: number): void {
  confirmingId.value = id
  deleteFiles.value = false
}

function cancelDelete(): void {
  confirmingId.value = null
}

function confirmDelete(id: number): void {
  const withFiles = deleteFiles.value
  confirmingId.value = null
  emit('delete', id, withFiles)
}
</script>

<template>
  <section class="panel">
    <div v-if="loading && torrents.length === 0" class="empty">正在加载 torrent 列表…</div>

    <div v-else-if="torrents.length === 0" class="empty">
      <p class="empty-title">还没有 torrent</p>
      <p class="muted">点击「添加 Torrent」，或把 <code>.torrent</code> 文件拖到页面上。</p>
      <button class="btn primary" @click="emit('request-add')">添加 Torrent</button>
    </div>

    <ul v-else class="torrent-list">
      <li v-for="t in torrents" :key="t.id" class="torrent-row">
        <div class="row-main">
          <div class="row-title">
            <a class="name" :href="`#/torrent/${t.id}`">{{ t.name }}</a>
            <span class="badge" :class="`state-${t.state}`">{{ stateLabel(t.state) }}</span>
          </div>

          <div
            class="progress"
            role="progressbar"
            :aria-valuenow="Math.round(t.progress * 100)"
            aria-valuemin="0"
            aria-valuemax="100"
          >
            <div
              class="progress-fill"
              :class="{
                done: t.state === 'done' || t.state === 'seeding',
                failed: t.state === 'error',
              }"
              :style="{ width: formatPercent(t.progress) }"
            ></div>
          </div>

          <div class="row-meta">
            <span>{{ formatPercent(t.progress) }}</span>
            <span>{{ formatBytes(t.downloaded_bytes) }} / {{ formatBytes(t.total_bytes) }}</span>
            <span>↓ {{ formatSpeed(t.down_bps) }}</span>
            <span>peers {{ t.peers }}</span>
          </div>

          <div v-if="t.error" class="row-error">错误：{{ t.error }}</div>
        </div>

        <div class="row-actions">
          <template v-if="confirmingId === t.id">
            <label class="check">
              <input v-model="deleteFiles" type="checkbox" />
              同时删除已下载文件
            </label>
            <button class="btn danger" @click="confirmDelete(t.id)">确认删除</button>
            <button class="btn ghost" @click="cancelDelete">取消</button>
          </template>
          <template v-else>
            <button
              v-if="t.state === 'paused'"
              class="btn ghost"
              @click="emit('resume', t.id)"
            >
              恢复
            </button>
            <button
              v-else-if="
                t.state === 'queued' ||
                t.state === 'verifying' ||
                t.state === 'downloading' ||
                t.state === 'seeding'
              "
              class="btn ghost"
              @click="emit('pause', t.id)"
            >
              暂停
            </button>
            <button class="btn ghost danger-text" @click="askDelete(t.id)">删除</button>
          </template>
        </div>
      </li>
    </ul>
  </section>
</template>
