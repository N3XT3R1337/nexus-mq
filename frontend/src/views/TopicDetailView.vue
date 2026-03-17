<template>
  <div class="topic-detail">
    <div class="detail-header">
      <div class="header-left">
        <button class="back-btn" @click="$router.push('/topics')">
          <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2">
            <path d="M19 12H5M12 19l-7-7 7-7" />
          </svg>
        </button>
        <div>
          <h2 class="topic-name">{{ name }}</h2>
          <div class="topic-meta" v-if="topic">
            {{ topic.partitionCount }} partitions &middot; {{ topic.replicationFactor }}x replication &middot;
            Created {{ formatDate(topic.createdAt) }}
          </div>
        </div>
      </div>
      <div class="header-stats" v-if="topic">
        <div class="stat-pill">
          <span class="pill-value throughput-in">{{ formatRate(topic.throughputIn) }}</span>
          <span class="pill-label">in</span>
        </div>
        <div class="stat-pill">
          <span class="pill-value throughput-out">{{ formatRate(topic.throughputOut) }}</span>
          <span class="pill-label">out</span>
        </div>
        <div class="stat-pill">
          <span class="pill-value">{{ formatNumber(topic.totalMessages) }}</span>
          <span class="pill-label">messages</span>
        </div>
      </div>
    </div>

    <div v-if="topicsStore.loading" class="loading-state">Loading topic details...</div>

    <template v-else-if="topic">
      <div class="detail-grid">
        <div class="config-card">
          <h3 class="card-title">Configuration</h3>
          <div class="config-list">
            <div class="config-item">
              <span class="config-key">Retention Time</span>
              <span class="config-value">{{ formatRetention(topic.retentionMs) }}</span>
            </div>
            <div class="config-item">
              <span class="config-key">Retention Size</span>
              <span class="config-value">{{ topic.retentionBytes > 0 ? formatBytes(topic.retentionBytes) : 'Unlimited' }}</span>
            </div>
            <div class="config-item">
              <span class="config-key">Partitions</span>
              <span class="config-value">{{ topic.partitionCount }}</span>
            </div>
            <div class="config-item">
              <span class="config-key">Replication Factor</span>
              <span class="config-value">{{ topic.replicationFactor }}</span>
            </div>
          </div>
        </div>

        <div class="lag-visual-card">
          <h3 class="card-title">Partition Offset Distribution</h3>
          <div class="partition-bars">
            <div v-for="p in topic.partitions" :key="p.id" class="partition-bar-row">
              <span class="partition-id">P{{ p.id }}</span>
              <div class="bar-track">
                <div class="bar-fill" :style="{ width: partitionPercent(p.messageCount) + '%' }"></div>
              </div>
              <span class="bar-value">{{ formatNumber(p.messageCount) }}</span>
            </div>
          </div>
        </div>
      </div>

      <div class="partition-table-card">
        <h3 class="card-title">Partitions</h3>
        <div class="table-wrapper">
          <table class="data-table">
            <thead>
              <tr>
                <th>ID</th>
                <th>Leader</th>
                <th>Replicas</th>
                <th>ISR</th>
                <th>Start Offset</th>
                <th>End Offset</th>
                <th>Messages</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="p in topic.partitions" :key="p.id">
                <td class="mono">{{ p.id }}</td>
                <td>
                  <span class="leader-badge">{{ p.leader }}</span>
                </td>
                <td>
                  <span v-for="(r, idx) in p.replicas" :key="r" class="replica-tag">
                    {{ r }}{{ idx < p.replicas.length - 1 ? '' : '' }}
                  </span>
                </td>
                <td>
                  <span
                    v-for="(r, idx) in p.isr"
                    :key="r"
                    class="isr-tag"
                    :class="{ 'isr-synced': p.isr.includes(r) }"
                  >
                    {{ r }}
                  </span>
                </td>
                <td class="mono">{{ p.startOffset.toLocaleString() }}</td>
                <td class="mono">{{ p.endOffset.toLocaleString() }}</td>
                <td class="mono">{{ p.messageCount.toLocaleString() }}</td>
                <td>
                  <StatusBadge :status="p.isr.length >= p.replicas.length ? 'online' : 'degraded'" />
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup lang="ts">
import { onMounted, computed } from 'vue'
import { useTopicsStore } from '../stores/topics'
import StatusBadge from '../components/StatusBadge.vue'

const props = defineProps<{
  name: string
}>()

const topicsStore = useTopicsStore()
const topic = computed(() => topicsStore.currentTopic)

const maxMessages = computed(() => {
  if (!topic.value) return 1
  return Math.max(...topic.value.partitions.map((p) => p.messageCount), 1)
})

function partitionPercent(count: number): number {
  return (count / maxMessages.value) * 100
}

function formatNumber(n: number): string {
  if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M'
  if (n >= 1000) return (n / 1000).toFixed(1) + 'K'
  return n.toLocaleString()
}

function formatRate(n: number): string {
  if (n >= 1000) return (n / 1000).toFixed(1) + 'K/s'
  return n.toFixed(0) + '/s'
}

function formatRetention(ms: number): string {
  const hours = ms / 3600000
  if (hours >= 168) return (hours / 168).toFixed(0) + ' weeks'
  if (hours >= 24) return (hours / 24).toFixed(0) + ' days'
  return hours.toFixed(0) + ' hours'
}

function formatBytes(bytes: number): string {
  if (bytes >= 1073741824) return (bytes / 1073741824).toFixed(1) + ' GB'
  if (bytes >= 1048576) return (bytes / 1048576).toFixed(1) + ' MB'
  return (bytes / 1024).toFixed(1) + ' KB'
}

function formatDate(date: string): string {
  return new Date(date).toLocaleDateString(undefined, {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
  })
}

onMounted(() => {
  topicsStore.loadTopic(props.name)
})
</script>

<style scoped>
.topic-detail {
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.detail-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.header-left {
  display: flex;
  align-items: center;
  gap: 16px;
}
.back-btn {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 8px;
  padding: 8px;
  color: #94a3b8;
  cursor: pointer;
  transition: all 0.15s;
}
.back-btn:hover {
  border-color: #6366f1;
  color: #6366f1;
}
.topic-name {
  font-size: 1.25rem;
  font-weight: 700;
  color: #e2e8f0;
  margin: 0;
  font-family: 'JetBrains Mono', 'Fira Code', monospace;
}
.topic-meta {
  font-size: 0.8125rem;
  color: #64748b;
  margin-top: 4px;
}
.header-stats {
  display: flex;
  gap: 12px;
}
.stat-pill {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 8px 14px;
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 8px;
}
.pill-value {
  font-size: 0.9375rem;
  font-weight: 700;
  color: #e2e8f0;
  font-variant-numeric: tabular-nums;
}
.pill-label {
  font-size: 0.75rem;
  color: #475569;
}
.throughput-in { color: #22d3ee; }
.throughput-out { color: #6366f1; }
.loading-state {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 64px;
  color: #475569;
}
.detail-grid {
  display: grid;
  grid-template-columns: 1fr 1.5fr;
  gap: 16px;
}
.config-card, .lag-visual-card, .partition-table-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  padding: 20px;
}
.card-title {
  font-size: 0.875rem;
  font-weight: 600;
  color: #94a3b8;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0 0 16px;
}
.config-list {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.config-item {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 10px 0;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.config-key {
  font-size: 0.8125rem;
  color: #64748b;
}
.config-value {
  font-size: 0.8125rem;
  color: #e2e8f0;
  font-weight: 500;
  font-family: 'JetBrains Mono', 'Fira Code', monospace;
}
.partition-bars {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.partition-bar-row {
  display: flex;
  align-items: center;
  gap: 12px;
}
.partition-id {
  font-size: 0.75rem;
  color: #64748b;
  width: 28px;
  flex-shrink: 0;
  font-family: 'JetBrains Mono', monospace;
}
.bar-track {
  flex: 1;
  height: 20px;
  background: rgba(30, 30, 46, 0.5);
  border-radius: 4px;
  overflow: hidden;
}
.bar-fill {
  height: 100%;
  background: linear-gradient(90deg, #6366f1, #22d3ee);
  border-radius: 4px;
  transition: width 0.3s ease;
}
.bar-value {
  font-size: 0.75rem;
  color: #94a3b8;
  width: 48px;
  text-align: right;
  font-variant-numeric: tabular-nums;
}
.table-wrapper {
  overflow-x: auto;
}
.data-table {
  width: 100%;
  border-collapse: collapse;
}
.data-table th {
  text-align: left;
  padding: 10px 14px;
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  border-bottom: 1px solid #1e1e2e;
}
.data-table td {
  padding: 10px 14px;
  font-size: 0.8125rem;
  color: #94a3b8;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.mono {
  font-family: 'JetBrains Mono', 'Fira Code', monospace;
}
.leader-badge {
  background: rgba(99, 102, 241, 0.15);
  color: #6366f1;
  padding: 2px 8px;
  border-radius: 4px;
  font-size: 0.75rem;
  font-weight: 600;
}
.replica-tag, .isr-tag {
  display: inline-block;
  background: #1e1e2e;
  padding: 2px 8px;
  border-radius: 4px;
  font-size: 0.75rem;
  margin-right: 4px;
  color: #94a3b8;
}
.isr-synced {
  background: rgba(16, 185, 129, 0.15);
  color: #10b981;
}
</style>
