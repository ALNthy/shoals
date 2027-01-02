<script setup lang="ts">
// 添加 torrent 对话框（M28 适配网页添加 BT 链接）：支持粘贴磁力链接 / `.torrent` URL
// （后端解析元数据或下载后加入会话），也可切换到文件选择；拖拽上传仍由 AppShell 全局处理。

import { ref, watch } from 'vue'
import { NButton, NInput, NModal } from 'naive-ui'
import Icon from './Icon.vue'
import { ApiError } from '../api'
import { useTorrentsStore } from '../stores/torrents'
import { t } from '../i18n'

const props = defineProps<{
  /** 对话框是否显示（v-model:show）。 */
  show: boolean
}>()

const emit = defineEmits<{
  /** 显示状态变化（可关闭时由遮罩/Esc/取消触发）。 */
  (e: 'update:show', show: boolean): void
  /** 请求选择本地 `.torrent` 文件（由 AppShell 触发隐藏的 file input）。 */
  (e: 'choose-file'): void
}>()

const torrents = useTorrentsStore()
/** 链接输入框内容（magnet: 或 http(s):// .torrent）。 */
const link = ref('')
/** 正在提交（后端解析磁力元数据/下载 `.torrent` 可能耗时数秒）。 */
const submitting = ref(false)
/** 提交失败的错误提示（后端消息或本地化回退）。 */
const error = ref<string | null>(null)

watch(
  () => props.show,
  (visible) => {
    if (visible) {
      link.value = ''
      error.value = null
      submitting.value = false
    }
  },
)

/** 关闭对话框（提交中不允许关闭，避免误以为已取消）。 */
function close(): void {
  if (submitting.value) return
  emit('update:show', false)
}

function onShowChange(value: boolean): void {
  if (!value) close()
}

/** 提交链接：成功后关闭对话框（新任务由返回摘要/SSE 出现在列表）；失败时在对话框内显示原因。 */
async function submit(): Promise<void> {
  if (submitting.value) return
  const trimmed = link.value.trim()
  if (!trimmed) {
    error.value = t('add.linkEmpty')
    return
  }
  submitting.value = true
  error.value = null
  try {
    await torrents.addLink(trimmed)
    emit('update:show', false)
  } catch (err) {
    error.value = err instanceof ApiError ? err.message : t('add.failed')
  } finally {
    submitting.value = false
  }
}

/** 切换到本地文件选择：先关闭对话框再触发隐藏的 file input。 */
function chooseFile(): void {
  if (submitting.value) return
  emit('update:show', false)
  emit('choose-file')
}
</script>

<template>
  <NModal
    :show="show"
    preset="card"
    :title="t('add.title')"
    :bordered="false"
    :mask-closable="!submitting"
    style="width: min(540px, 94vw)"
    @update:show="onShowChange"
  >
    <div class="add-modal" data-testid="add-modal">
      <label class="add-label" for="add-link-input">{{ t('add.linkLabel') }}</label>
      <div class="add-link-box" data-testid="add-link-box">
        <NInput
          v-model:value="link"
          :placeholder="t('add.linkPlaceholder')"
          :disabled="submitting"
          :input-props="{ 'aria-label': t('add.linkAria'), id: 'add-link-input' }"
          @keydown.enter="submit"
        />
      </div>
      <p v-if="error" class="error-text add-error" role="alert" data-testid="add-link-error">
        {{ error }}
      </p>
      <div class="add-actions">
        <NButton size="small" :disabled="submitting" data-testid="add-choose-file" @click="chooseFile">
          <template #icon><Icon name="plus" :size="14" /></template>
          {{ t('add.chooseFile') }}
        </NButton>
        <span class="add-spacer" />
        <NButton size="small" :disabled="submitting" data-testid="add-cancel" @click="close">
          {{ t('add.cancel') }}
        </NButton>
        <NButton
          size="small"
          type="primary"
          :loading="submitting"
          data-testid="add-link-submit"
          @click="submit"
        >
          {{ submitting ? t('add.fetching') : t('add.submit') }}
        </NButton>
      </div>
      <p class="muted add-hint">{{ t('add.hint') }}</p>
    </div>
  </NModal>
</template>
