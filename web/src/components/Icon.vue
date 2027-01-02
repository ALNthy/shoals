<script setup lang="ts">
// 内联 SVG 图标（M28）：不引图标库；24x24 viewBox、currentColor 描边，随主题与文字颜色变化。
// `aria-hidden` 默认隐藏（图标按钮的可访问名称由外层按钮的 aria-label 提供）。

import { computed } from 'vue'

const props = withDefaults(
  defineProps<{
    /** 图标名（见下方路径表；未知名称渲染为空）。 */
    name: string
    /** 像素尺寸（宽高相同）。 */
    size?: number
  }>(),
  { size: 16 },
)

/** 每个图标的 SVG path 列表（stroke 风格，圆角连接）。 */
const ICON_PATHS: Record<string, string[]> = {
  plus: ['M12 5v14', 'M5 12h14'],
  pause: ['M8 5v14', 'M16 5v14'],
  play: ['M7 4l13 8-13 8z'],
  trash: ['M4 7h16', 'M9 7V4h6v3', 'M6 7l1 13h10l1-13', 'M10 11v6', 'M14 11v6'],
  settings: [
    'M4 21v-7',
    'M4 10V3',
    'M12 21v-9',
    'M12 8V3',
    'M20 21v-5',
    'M20 12V3',
    'M1 14h6',
    'M9 8h6',
    'M17 16h6',
  ],
  sun: [
    'M12 2v2',
    'M12 20v2',
    'M4.93 4.93l1.41 1.41',
    'M17.66 17.66l1.41 1.41',
    'M2 12h2',
    'M20 12h2',
    'M4.93 19.07l1.41-1.41',
    'M17.66 6.34l1.41-1.41',
    'M12 8a4 4 0 1 0 0 8a4 4 0 1 0 0-8',
  ],
  moon: ['M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z'],
  monitor: ['M3 4h18v12H3z', 'M8 20h8', 'M12 16v4'],
  globe: [
    'M12 2a10 10 0 1 0 0 20a10 10 0 1 0 0-20',
    'M2 12h20',
    'M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z',
  ],
  search: ['M11 3a8 8 0 1 0 0 16a8 8 0 1 0 0-16', 'M21 21l-4.35-4.35'],
  waves: ['M2 9c2.5-2 5-2 7.5 0s5 2 7.5 0', 'M2 15c2.5-2 5-2 7.5 0s5 2 7.5 0'],
  close: ['M18 6 6 18', 'M6 6l12 12'],
  info: ['M12 2a10 10 0 1 0 0 20a10 10 0 1 0 0-20', 'M12 16v-4', 'M12 8h.01'],
  chevron: ['M9 6l6 6-6 6'],
}

const paths = computed(() => ICON_PATHS[props.name] ?? [])
</script>

<template>
  <svg
    class="icon"
    :width="size"
    :height="size"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="2"
    stroke-linecap="round"
    stroke-linejoin="round"
    aria-hidden="true"
    focusable="false"
  >
    <path v-for="(d, index) in paths" :key="index" :d="d" />
  </svg>
</template>
