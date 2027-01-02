<script setup lang="ts">
// 传输总览（海雾浅滩主题的视觉焦点）：全局实时速度大数字 + 下载中/做种中/连接数/已完成摘要。
// 数据来自后端全局传输统计 API（`GET /api/v1/transfer`，SSE `transfer` 事件每秒刷新；
// 由 torrents store 维护 `transfer`；M28 适配）。

import { computed } from 'vue'
import { useTorrentsStore } from '../stores/torrents'
import { t } from '../i18n'
import { formatSpeed } from '../format'

const torrents = useTorrentsStore()

const totalDown = computed(() => torrents.transfer?.down_bps ?? 0)
const totalUp = computed(() => torrents.transfer?.up_bps ?? 0)
const connectionsTotal = computed(() => torrents.transfer?.connections ?? 0)
const counts = computed(() => torrents.transfer?.counts ?? null)

/** `formatSpeed` 输出形如 "1.2 MB/s"：拆出数字与单位，便于大数字与单位分层排版。 */
function splitSpeed(text: string): { value: string; unit: string } {
  const gap = text.indexOf(' ')
  if (gap === -1) return { value: text, unit: '' }
  return { value: text.slice(0, gap), unit: text.slice(gap + 1) }
}

const downParts = computed(() => splitSpeed(formatSpeed(totalDown.value)))
const upParts = computed(() => splitSpeed(formatSpeed(totalUp.value)))
</script>

<template>
  <section class="tide-summary" :aria-label="t('tide.label')">
    <div class="tide-lead">
      <p class="tide-eyebrow">
        <span class="tide-live" aria-hidden="true" />
        {{ t('tide.eyebrow') }}
      </p>
      <div
        class="global-speed"
        data-testid="global-speed"
        :title="t('col.down') + ' / ' + t('col.up')"
      >
        <div class="tide-metric tide-down">
          <span class="tide-metric-label">
            <span class="tide-arrow" aria-hidden="true">↓</span>{{ t('col.down') }}
          </span>
          <span class="tide-value">
            <span class="tide-number">{{ downParts.value }}</span>
            <span class="tide-unit">{{ downParts.unit }}</span>
          </span>
        </div>
        <div class="tide-metric tide-up">
          <span class="tide-metric-label">
            <span class="tide-arrow" aria-hidden="true">↑</span>{{ t('col.up') }}
          </span>
          <span class="tide-value">
            <span class="tide-number">{{ upParts.value }}</span>
            <span class="tide-unit">{{ upParts.unit }}</span>
          </span>
        </div>
      </div>
    </div>

    <dl class="tide-facts">
      <div class="tide-fact" data-testid="tide-fact-downloading">
        <dt>{{ t('state.downloading') }}</dt>
        <dd>{{ counts?.downloading ?? 0 }}</dd>
      </div>
      <div class="tide-fact" data-testid="tide-fact-seeding">
        <dt>{{ t('state.seeding') }}</dt>
        <dd>{{ counts?.seeding ?? 0 }}</dd>
      </div>
      <div class="tide-fact">
        <dt>{{ t('tide.connections') }}</dt>
        <dd data-testid="tide-connections">{{ connectionsTotal }}</dd>
      </div>
      <div class="tide-fact" data-testid="tide-fact-done">
        <dt>{{ t('state.done') }}</dt>
        <dd>{{ counts?.done ?? 0 }}</dd>
      </div>
    </dl>
  </section>
</template>
