// UI 偏好与全局界面状态（M28，Pinia store）：
// - 主题模式（light / dark / auto，持久化 `shoals.theme`；auto 跟随 prefers-color-scheme）；
// - 详情抽屉的 torrent id（与 hash 路由 `#/torrent/<id>` 同步）；
// - 设置对话框与删除确认对话框的开关状态。

import { defineStore } from 'pinia'
import { computed, ref, watch } from 'vue'

/** 主题模式。 */
export type ThemeMode = 'auto' | 'light' | 'dark'

/** localStorage 中的主题键。 */
const THEME_KEY = 'shoals.theme'

function initialTheme(): ThemeMode {
  try {
    const stored = localStorage.getItem(THEME_KEY)
    if (stored === 'light' || stored === 'dark' || stored === 'auto') return stored
  } catch {
    // 存储不可用：回退默认。
  }
  return 'auto'
}

function readRouteId(): number | null {
  const match = /^#\/torrent\/(\d+)$/.exec(window.location.hash)
  return match ? Number(match[1]) : null
}

export const useUiStore = defineStore('ui', () => {
  const themeMode = ref<ThemeMode>(initialTheme())
  /** 系统偏好是否深色（auto 模式下使用；由 matchMedia 更新）。 */
  const osDark = ref(false)
  /** 详情抽屉当前 torrent id（null = 关闭）。 */
  const detailId = ref<number | null>(readRouteId())
  /** 设置对话框是否打开。 */
  const settingsOpen = ref(false)
  /** 待确认删除的 torrent id 列表（null = 无确认框）。 */
  const deleteRequest = ref<number[] | null>(null)

  const isDark = computed(
    () => themeMode.value === 'dark' || (themeMode.value === 'auto' && osDark.value),
  )

  let initialized = false

  /** 设置主题模式并持久化。 */
  function setThemeMode(mode: ThemeMode): void {
    themeMode.value = mode
    try {
      localStorage.setItem(THEME_KEY, mode)
    } catch {
      // 存储不可用：仅本次会话生效。
    }
  }

  /** 打开（或关闭，传入 null）详情抽屉；同步 hash 路由。 */
  function openDetail(id: number | null): void {
    detailId.value = id
    const target = id === null ? '#/' : `#/torrent/${id}`
    if (window.location.hash !== target) {
      window.location.hash = target
    }
  }

  /** 请求删除确认（由工具栏/行按钮调用；确认流程在 DeleteModal）。 */
  function requestDelete(ids: number[]): void {
    if (ids.length > 0) deleteRequest.value = [...ids]
  }

  /**
   * 初始化浏览器侧监听（在 App 挂载时调用一次）：
   * 监听系统深浅色变化、hash 路由变化，并把主题同步到 `<html data-theme>`。
   */
  function init(): void {
    if (initialized) return
    initialized = true
    const media = window.matchMedia('(prefers-color-scheme: dark)')
    osDark.value = media.matches
    media.addEventListener('change', (event) => {
      osDark.value = event.matches
    })
    window.addEventListener('hashchange', () => {
      detailId.value = readRouteId()
    })
    watch(
      isDark,
      (dark) => {
        document.documentElement.dataset.theme = dark ? 'dark' : 'light'
      },
      { immediate: true },
    )
  }

  return {
    themeMode,
    isDark,
    detailId,
    settingsOpen,
    deleteRequest,
    setThemeMode,
    openDetail,
    requestDelete,
    init,
  }
})
