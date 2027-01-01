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

/** 状态的中文展示名。 */
export function stateLabel(state: string): string {
  switch (state) {
    case 'queued':
      return '排队中'
    case 'verifying':
      return '校验中'
    case 'downloading':
      return '下载中'
    case 'paused':
      return '已暂停'
    case 'done':
      return '已完成'
    case 'seeding':
      return '做种中'
    case 'error':
      return '出错'
    default:
      return state
  }
}
