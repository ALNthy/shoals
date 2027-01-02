<script setup lang="ts">
// 设置对话框（M28，qBittorrent 选项对话框形态）：下载（默认目录只读）、速度（全局限速）、
// 队列（并发上限）、Web UI（主题与语言，立即生效并持久化）。速度/队列保存走 PATCH /session。

import { computed, ref, watch } from 'vue'
import { NButton, NInputNumber, NModal, NRadioButton, NRadioGroup, useMessage } from 'naive-ui'
import { ApiError } from '../api'
import TabsBar from './TabsBar.vue'
import { useSessionStore } from '../stores/session'
import { useUiStore, type ThemeMode } from '../stores/ui'
import { locale, setLocale, t, type Locale } from '../i18n'
import { bpsToKbps, countToU64, kbpsToBps } from '../format'

const ui = useUiStore()
const session = useSessionStore()
const message = useMessage()

/** 当前标签页（TabsBar 的键）。 */
const activeTab = ref<string>('speed')
/** 全局限速输入（KB/s）与队列并发上限输入（null 视为 0）。 */
const downKbps = ref<number | null>(0)
const upKbps = ref<number | null>(0)
const maxDownloads = ref<number | null>(0)
const maxSeeds = ref<number | null>(0)
/** 保存中。 */
const saving = ref(false)

/** 设置标签项。 */
const tabs = computed(() => [
  { key: 'speed', label: t('settings.tab.speed') },
  { key: 'queue', label: t('settings.tab.queue') },
  { key: 'downloads', label: t('settings.tab.downloads') },
  { key: 'ui', label: t('settings.tab.ui') },
])

/** 从会话信息同步输入框。 */
function syncFromSession(): void {
  const info = session.info
  downKbps.value = bpsToKbps(info?.max_down_bps ?? 0)
  upKbps.value = bpsToKbps(info?.max_up_bps ?? 0)
  maxDownloads.value = info?.max_active_downloads ?? 0
  maxSeeds.value = info?.max_active_seeds ?? 0
}

/** 打开对话框时重置标签并拉取最新会话信息（进入后再次同步，覆盖打开瞬间的旧值）。 */
watch(
  () => ui.settingsOpen,
  async (open) => {
    if (!open) return
    activeTab.value = 'speed'
    syncFromSession()
    await session.load()
    if (ui.settingsOpen) syncFromSession()
  },
)

function onShowChange(value: boolean): void {
  ui.settingsOpen = value
}

/** 保存全局限速与队列并发上限（PATCH /session，立即生效）。 */
async function save(): Promise<void> {
  if (saving.value) return
  saving.value = true
  try {
    await session.save({
      max_down_bps: kbpsToBps(downKbps.value ?? 0),
      max_up_bps: kbpsToBps(upKbps.value ?? 0),
      max_active_downloads: countToU64(maxDownloads.value ?? 0),
      max_active_seeds: countToU64(maxSeeds.value ?? 0),
    })
    message.success(t('settings.saved'))
    ui.settingsOpen = false
  } catch (err) {
    message.error(err instanceof ApiError ? err.message : t('settings.saveFailed'))
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <NModal
    :show="ui.settingsOpen"
    preset="card"
    :title="t('settings.title')"
    :bordered="false"
    style="width: min(620px, 94vw)"
    @update:show="onShowChange"
  >
    <div data-testid="settings-modal">
      <TabsBar v-model:active="activeTab" :tabs="tabs" />
      <div v-if="activeTab === 'speed'" class="tab-pane" role="tabpanel">
          <div class="settings-form">
            <label class="form-row">
              <span class="form-label">{{ t('settings.downLimit') }}</span>
              <div class="num-input" data-testid="settings-down">
                <NInputNumber v-model:value="downKbps" size="small" :min="0" :step="64" />
              </div>
              <span class="muted">{{ t('settings.kbps') }}</span>
            </label>
            <label class="form-row">
              <span class="form-label">{{ t('settings.upLimit') }}</span>
              <div class="num-input" data-testid="settings-up">
                <NInputNumber v-model:value="upKbps" size="small" :min="0" :step="64" />
              </div>
              <span class="muted">{{ t('settings.kbps') }}</span>
            </label>
            <p class="muted">{{ t('settings.zeroUnlimited') }}</p>
          </div>
      </div>

      <div v-else-if="activeTab === 'queue'" class="tab-pane" role="tabpanel">
          <div class="settings-form">
            <label class="form-row">
              <span class="form-label">{{ t('settings.maxDownloads') }}</span>
              <div class="num-input" data-testid="settings-max-downloads">
                <NInputNumber v-model:value="maxDownloads" size="small" :min="0" :step="1" />
              </div>
            </label>
            <label class="form-row">
              <span class="form-label">{{ t('settings.maxSeeds') }}</span>
              <div class="num-input" data-testid="settings-max-seeds">
                <NInputNumber v-model:value="maxSeeds" size="small" :min="0" :step="1" />
              </div>
            </label>
            <p class="muted">{{ t('settings.zeroUnlimited') }}</p>
          </div>
      </div>

      <div v-else-if="activeTab === 'downloads'" class="tab-pane" role="tabpanel">
          <div class="settings-form">
            <div class="form-row">
              <span class="form-label">{{ t('settings.outDir') }}</span>
              <code class="mono-hash" data-testid="settings-out-dir">
                {{ session.info?.default_out_dir ?? '—' }}
              </code>
            </div>
            <p class="muted">{{ t('settings.outDirHint') }}</p>
          </div>
      </div>

      <div v-else-if="activeTab === 'ui'" class="tab-pane" role="tabpanel">
          <div class="settings-form">
            <div class="form-row">
              <span class="form-label">{{ t('settings.appearance') }}</span>
              <NRadioGroup
                :value="ui.themeMode"
                size="small"
                data-testid="theme-group"
                @update:value="(value) => ui.setThemeMode(value as ThemeMode)"
              >
                <NRadioButton value="light">{{ t('theme.light') }}</NRadioButton>
                <NRadioButton value="dark">{{ t('theme.dark') }}</NRadioButton>
                <NRadioButton value="auto">{{ t('theme.auto') }}</NRadioButton>
              </NRadioGroup>
            </div>
            <div class="form-row">
              <span class="form-label">{{ t('settings.language') }}</span>
              <NRadioGroup
                :value="locale"
                size="small"
                data-testid="locale-group"
                @update:value="(value) => setLocale(value as Locale)"
              >
                <NRadioButton value="zh">{{ t('lang.zh') }}</NRadioButton>
                <NRadioButton value="en">{{ t('lang.en') }}</NRadioButton>
              </NRadioGroup>
            </div>
          </div>
      </div>

      <div class="modal-footer">
        <NButton size="small" data-testid="settings-cancel" @click="ui.settingsOpen = false">
          {{ t('settings.cancel') }}
        </NButton>
        <NButton
          size="small"
          type="primary"
          :loading="saving"
          data-testid="settings-save"
          @click="save"
        >
          {{ saving ? t('settings.saving') : t('settings.save') }}
        </NButton>
      </div>
    </div>
  </NModal>
</template>
