// 主题配置（M28）：浅色「暖沙」/ 深色「墨青」两套 Naive UI themeOverrides。
// 与 style.css 的 `--accent / --panel / --ink` 等 token 对应，由 stores/ui.ts 写入 data-theme。

import type { GlobalThemeOverrides } from 'naive-ui'

const FONT_FAMILY =
  "'Segoe UI Variable Text', 'Segoe UI', -apple-system, BlinkMacSystemFont, 'PingFang SC', 'Microsoft YaHei', 'Noto Sans SC', sans-serif"
const FONT_FAMILY_MONO =
  "'Cascadia Mono', 'Cascadia Code', ui-monospace, 'SFMono-Regular', Consolas, monospace"

/** 浅色主题覆盖：暖沙纸底、海青主色、柔和大圆角。 */
export const lightThemeOverrides: GlobalThemeOverrides = {
  common: {
    primaryColor: '#0c7a6e',
    primaryColorHover: '#0e8a7c',
    primaryColorPressed: '#08645b',
    primaryColorSuppl: '#0e8a7c',
    infoColor: '#2b7bb0',
    successColor: '#1f7a54',
    warningColor: '#98620e',
    errorColor: '#b23a32',
    textColorBase: '#182b2d',
    textColor1: '#182b2d',
    textColor2: '#334744',
    textColor3: '#61716d',
    placeholderColor: '#61716d',
    borderRadius: '12px',
    borderRadiusSmall: '9px',
    fontSize: '13px',
    fontSizeSmall: '12px',
    fontFamily: FONT_FAMILY,
    fontFamilyMono: FONT_FAMILY_MONO,
    bodyColor: '#f3f0e8',
    cardColor: '#fcfaf5',
    modalColor: '#fcfaf5',
    popoverColor: '#fcfaf5',
    borderColor: '#e1dacd',
    dividerColor: '#e5dfd3',
  },
}

/** 深色主题覆盖：Naive UI 的 darkTheme 之上换成墨青底与潮光强调色。 */
export const darkThemeOverrides: GlobalThemeOverrides = {
  common: {
    // 实心主按钮用中深海青，保证白色文字对比度；亮薄荷只用于浅底上的文字/线条（见 style.css）。
    primaryColor: '#0d7f72',
    primaryColorHover: '#109183',
    primaryColorPressed: '#0a665c',
    primaryColorSuppl: '#109183',
    infoColor: '#5aa7d8',
    successColor: '#4dbb87',
    warningColor: '#d9a855',
    errorColor: '#e06c64',
    textColorBase: '#eaf2ec',
    textColor1: '#eaf2ec',
    textColor2: '#c6d5d1',
    textColor3: '#93a8a4',
    placeholderColor: '#8ea29e',
    borderRadius: '12px',
    borderRadiusSmall: '9px',
    fontSize: '13px',
    fontSizeSmall: '12px',
    fontFamily: FONT_FAMILY,
    fontFamilyMono: FONT_FAMILY_MONO,
    bodyColor: '#0a1618',
    cardColor: '#112124',
    modalColor: '#112124',
    popoverColor: '#16292c',
    borderColor: '#1f383b',
    dividerColor: '#1e3538',
  },
}
