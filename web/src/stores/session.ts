// 会话信息 store（M28，Pinia）：`GET /api/v1/session`（版本、默认下载目录、全局限速与队列上限）
// 以及通过 `PATCH /api/v1/session` 保存全局设置。

import { defineStore } from 'pinia'
import { ref } from 'vue'
import {
  getSession,
  updateSessionSettings,
  type SessionInfo,
  type SessionSettingsPatch,
} from '../api'

export const useSessionStore = defineStore('session', () => {
  /** 最近一次从后端取得的会话信息（null 表示尚未加载成功）。 */
  const info = ref<SessionInfo | null>(null)

  /** 拉取会话信息（失败时保留旧值，仅记录错误文本供诊断）。 */
  async function load(): Promise<void> {
    try {
      info.value = await getSession()
    } catch {
      // 后端暂不可用：由连接状态横幅提示，稍后重试。
    }
  }

  /** 保存全局设置（全局限速 + 队列并发上限），返回更新后的会话信息。 */
  async function save(patch: SessionSettingsPatch): Promise<SessionInfo> {
    const updated = await updateSessionSettings(patch)
    info.value = updated
    return updated
  }

  return { info, load, save }
})
