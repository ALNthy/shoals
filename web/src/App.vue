<script setup lang="ts">
// 根组件（M28）：配置 Naive UI 的深浅主题、中文/English locale，并提供全局消息容器。

import { NConfigProvider, NMessageProvider, darkTheme } from 'naive-ui'
import AppShell from './components/AppShell.vue'
import { useUiStore } from './stores/ui'
import { naiveDateLocale, naiveLocale } from './i18n'
import { darkThemeOverrides, lightThemeOverrides } from './theme'

const ui = useUiStore()
</script>

<template>
  <NConfigProvider
    :theme="ui.isDark ? darkTheme : null"
    :theme-overrides="ui.isDark ? darkThemeOverrides : lightThemeOverrides"
    :locale="naiveLocale"
    :date-locale="naiveDateLocale"
  >
    <NMessageProvider placement="top-right" :max="4">
      <AppShell />
    </NMessageProvider>
  </NConfigProvider>
</template>
