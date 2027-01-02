// 主题配置（M28）：浅色 / 深色两套 Naive UI themeOverrides（主色与圆角近似 qBittorrent 的蓝色风格）。
// 自有 CSS 变量见 style.css 的 `html[data-theme='...']`（由 stores/ui.ts 同步写入）。

import type { GlobalThemeOverrides } from 'naive-ui'

/** 浅色主题覆盖（主色 qbt 蓝、紧凑字号、4px 圆角）。 */
export const lightThemeOverrides: GlobalThemeOverrides = {
  common: {
    primaryColor: '#2f6fb0',
    primaryColorHover: '#3b82c4',
    primaryColorPressed: '#255a91',
    primaryColorSuppl: '#3b82c4',
    borderRadius: '4px',
    borderRadiusSmall: '3px',
    fontSize: '13px',
    fontSizeSmall: '12px',
    bodyColor: '#f4f5f7',
    cardColor: '#ffffff',
    modalColor: '#ffffff',
    popoverColor: '#ffffff',
    borderColor: '#dee1e5',
    dividerColor: '#e3e5e8',
  },
}

/** 深色主题覆盖（Naive UI 的 darkTheme 之上微调主色与背景）。 */
export const darkThemeOverrides: GlobalThemeOverrides = {
  common: {
    primaryColor: '#4f9be0',
    primaryColorHover: '#69ace8',
    primaryColorPressed: '#3a82c5',
    primaryColorSuppl: '#4f9be0',
    borderRadius: '4px',
    borderRadiusSmall: '3px',
    fontSize: '13px',
    fontSizeSmall: '12px',
    bodyColor: '#181a1d',
    cardColor: '#202327',
    modalColor: '#202327',
    popoverColor: '#25292e',
    borderColor: '#343940',
    dividerColor: '#343940',
  },
}
