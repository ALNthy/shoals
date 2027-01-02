<script setup lang="ts">
// 删除确认对话框（M28）：单个显示名称，多个显示数量；可选「同时删除已下载文件」。
// 确认后逐项调用既有 DELETE API（多选为前端串行批量），汇总错误用全局消息提示。

import { computed, ref, watch } from 'vue'
import { NButton, NCheckbox, NModal, useMessage } from 'naive-ui'
import { useTorrentsStore } from '../stores/torrents'
import { useUiStore } from '../stores/ui'
import { t } from '../i18n'

const ui = useUiStore()
const torrents = useTorrentsStore()
const message = useMessage()

/** 是否同时删除已下载文件（每次打开重置为 false）。 */
const deleteFiles = ref(false)
/** 删除进行中（防止重复确认）。 */
const deleting = ref(false)

const ids = computed(() => ui.deleteRequest ?? [])
const show = computed(() => ui.deleteRequest !== null)
const firstName = computed(() => {
  const first = ids.value[0]
  return first === undefined ? '' : (torrents.summaryOf(first)?.name ?? '')
})
const confirmText = computed(() =>
  ids.value.length === 1
    ? t('delete.confirmSingle', { name: firstName.value })
    : t('delete.confirmMulti', { count: ids.value.length }),
)

watch(show, (visible) => {
  if (visible) deleteFiles.value = false
})

function onShowChange(value: boolean): void {
  if (!value) ui.deleteRequest = null
}

function cancel(): void {
  ui.deleteRequest = null
}

/** 确认删除：清除确认框后调用 store 批量删除并提示结果。 */
async function confirm(): Promise<void> {
  if (deleting.value) return
  const target = [...ids.value]
  ui.deleteRequest = null
  deleting.value = true
  try {
    const { errors, removed } = await torrents.remove(target, deleteFiles.value)
    if (errors.length > 0) message.error(errors[0])
    else if (removed > 0) message.success(t('delete.done', { count: removed }))
  } finally {
    deleting.value = false
  }
}
</script>

<template>
  <NModal
    :show="show"
    preset="card"
    :title="t('delete.title')"
    :bordered="false"
    style="width: min(460px, 94vw)"
    @update:show="onShowChange"
  >
    <div class="delete-modal" data-testid="delete-modal">
      <p class="delete-text">{{ confirmText }}</p>
      <div class="delete-check" data-testid="delete-files-check">
        <NCheckbox v-model:checked="deleteFiles">{{ t('delete.files') }}</NCheckbox>
      </div>
      <div class="modal-footer">
        <NButton size="small" data-testid="delete-cancel" @click="cancel">
          {{ t('delete.cancel') }}
        </NButton>
        <NButton
          size="small"
          type="error"
          :loading="deleting"
          data-testid="delete-confirm"
          @click="confirm"
        >
          {{ t('delete.confirm') }}
        </NButton>
      </div>
    </div>
  </NModal>
</template>
