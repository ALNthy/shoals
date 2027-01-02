// 前端入口（M28）：安装 Pinia、初始化 `<html lang>`、挂载根组件。
import { createApp } from 'vue'
import { createPinia } from 'pinia'
import App from './App.vue'
import { initAuth } from './api'
import { applyDocumentLang } from './i18n'
import './style.css'

applyDocumentLang()
initAuth()
createApp(App).use(createPinia()).mount('#app')
