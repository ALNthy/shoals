<script setup lang="ts">
// 应用外壳（M28）：顶部工具栏 + 左侧状态栏 + 主列表 + 详情抽屉 + 设置/删除对话框；
// 持有隐藏的 `.torrent` 文件选择输入框并处理全窗口拖拽上传。运行在 NMessageProvider 内，
// 因此可直接使用 `useMessage()` 提供顶部消息通知。

import { onBeforeUnmount, onMounted, ref } from 'vue'
import { useMessage } from 'naive-ui'
import TopBar from './TopBar.vue'
import SideBar from './SideBar.vue'
import TransferSummary from './TransferSummary.vue'
import TorrentTable from './TorrentTable.vue'
import AddTorrentModal from './AddTorrentModal.vue'
import DetailDrawer from './DetailDrawer.vue'
import SettingsModal from './SettingsModal.vue'
import DeleteModal from './DeleteModal.vue'
import { useTorrentsStore } from '../stores/torrents'
import { useSessionStore } from '../stores/session'
import { useUiStore } from '../stores/ui'
import { t } from '../i18n'

const torrents = useTorrentsStore()
const session = useSessionStore()
const ui = useUiStore()
const message = useMessage()

/** 隐藏的文件选择输入框（由添加对话框的「选择文件」或拖拽触发）。 */
const fileInput = ref<HTMLInputElement | null>(null)
/** 添加 torrent 对话框（M28 适配：磁力/.torrent 链接输入 + 文件选择）是否打开。 */
const addOpen = ref(false)
/** 是否正在上传（按钮加载态）。 */
const uploading = ref(false)
/** 拖拽进入深度计数（在子元素间移动时保持遮罩直到真正离开窗口）。 */
let dragDepth = 0
const dragging = ref(false)

function openAddModal(): void {
  addOpen.value = true
}

function chooseFile(): void {
  addOpen.value = false
  fileInput.value?.click()
}

function onFileChosen(event: Event): void {
  const input = event.target as HTMLInputElement
  const files = input.files ? [...input.files] : []
  input.value = ''
  void uploadFiles(files)
}

/** 上传若干文件：失败信息用顶部消息提示（多条以分号连接）。 */
async function uploadFiles(files: File[]): Promise<void> {
  if (files.length === 0 || uploading.value) return
  uploading.value = true
  try {
    const errors = await torrents.addFiles(files)
    if (errors.length > 0) message.error(errors.join('；'), { duration: 5000 })
  } finally {
    uploading.value = false
  }
}

function onDragEnter(event: DragEvent): void {
  event.preventDefault()
  dragDepth += 1
  dragging.value = true
}

function onDragOver(event: DragEvent): void {
  event.preventDefault()
}

function onDragLeave(event: DragEvent): void {
  event.preventDefault()
  dragDepth = Math.max(0, dragDepth - 1)
  if (dragDepth === 0) dragging.value = false
}

function onDrop(event: DragEvent): void {
  event.preventDefault()
  dragDepth = 0
  dragging.value = false
  const files = event.dataTransfer?.files ? [...event.dataTransfer.files] : []
  void uploadFiles(files)
}

onMounted(() => {
  ui.init()
  torrents.start()
  void session.load()
})

onBeforeUnmount(() => {
  torrents.stop()
})
</script>

<template>
  <div
    class="shell"
    @dragenter="onDragEnter"
    @dragover="onDragOver"
    @dragleave="onDragLeave"
    @drop="onDrop"
  >
    <SideBar />
    <div class="workspace">
      <TopBar :uploading="uploading" @add="openAddModal" />
      <main class="content">
        <TransferSummary />
        <TorrentTable @add="openAddModal" />
      </main>
    </div>

    <AddTorrentModal v-model:show="addOpen" @choose-file="chooseFile" />

    <input
      ref="fileInput"
      class="file-input"
      type="file"
      accept=".torrent,application/x-bittorrent"
      multiple
      data-testid="file-input"
      @change="onFileChosen"
    />

    <DetailDrawer />
    <SettingsModal />
    <DeleteModal />

    <div v-if="dragging" class="drop-overlay" data-testid="drop-overlay">
      <div class="drop-box">{{ t('upload.dropHint') }}</div>
    </div>
  </div>
</template>
