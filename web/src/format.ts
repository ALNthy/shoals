// 数值格式化工具（M7；M28 状态文案移入 i18n）：字节、速率与百分比。
// 状态标签由 `i18n/index.ts` 的 `t('state.<state>')` 提供。

/** 把字节数格式化为 B / KB / MB / GB（1024 进制，保留一位小数）。 */
export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return '0 B'
  if (bytes < 1024) return `${Math.round(bytes)} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let value = bytes / 1024
  let unit = 0
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024
    unit += 1
  }
  return `${value.toFixed(1)} ${units[unit]}`
}

/** 速率（字节/秒）格式化。 */
export function formatSpeed(bytesPerSecond: number): string {
  return `${formatBytes(bytesPerSecond)}/s`
}

/** 进度比例（0..1）→ 百分比文本（向下取整，避免未完成时显示 100%）。 */
export function formatPercent(progress: number): string {
  if (!Number.isFinite(progress)) return '0%'
  const clamped = Math.min(1, Math.max(0, progress))
  return `${Math.floor(clamped * 100)}%`
}

/** KB/s 输入 → 字节/秒（非法/负数按 0 = 不限处理）。 */
export function kbpsToBps(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.round(value * 1024)) : 0
}

/** 字节/秒 → KB/s 数值（编辑框显示用，保留两位小数）。 */
export function bpsToKbps(bytesPerSecond: number): number {
  if (!Number.isFinite(bytesPerSecond) || bytesPerSecond <= 0) return 0
  return Math.round((bytesPerSecond / 1024) * 100) / 100
}

/** 并发数量输入 → 非负整数（非法/负数按 0 = 不限处理）。 */
export function countToU64(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.floor(value)) : 0
}
