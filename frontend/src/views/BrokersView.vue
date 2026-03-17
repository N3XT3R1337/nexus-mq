<template>
  <div class="brokers-view">
    <div class="brokers-stats">
      <div class="mini-stat">
        <span class="mini-stat-value">{{ brokers.length }}</span>
        <span class="mini-stat-label">Total Brokers</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ onlineCount }}</span>
        <span class="mini-stat-label">Online</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ totalPartitions }}</span>
        <span class="mini-stat-label">Total Partitions</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ totalLeaders }}</span>
        <span class="mini-stat-label">Leader Partitions</span>
      </div>
    </div>

    <div class="brokers-grid">
      <div v-for="broker in brokers" :key="broker.id" class="broker-card">
        <div class="broker-header">
          <div class="broker-identity">
            <div class="broker-id">Broker {{ broker.id }}</div>
            <div class="broker-host">{{ broker.host }}:{{ broker.port }}</div>
          </div>
          <div class="broker-badges">
            <span class="role-badge" :class="broker.role">{{ broker.role }}</span>
            <StatusBadge :status="broker.status" />
          </div>
        </div>

        <div class="broker-metrics">
          <div class="resource-section">
            <div class="resource-row">
              <span class="resource-label">CPU</span>
              <div class="resource-bar-track">
                <div
                  class="resource-bar-fill cpu-bar"
                  :style="{ width: broker.cpuUsage + '%' }"
                  :class="resourceClass(broker.cpuUsage)"
                ></div>
              </div>
              <span class="resource-value">{{ broker.cpuUsage.toFixed(1) }}%</span>
            </div>
            <div class="resource-row">
              <span class="resource-label">Memory</span>
              <div class="resource-bar-track">
                <div
                  class="resource-bar-fill mem-bar"
                  :style="{ width: broker.memoryUsage + '%' }"
                  :class="resourceClass(broker.memoryUsage)"
                ></div>
              </div>
              <span class="resource-value">{{ broker.memoryUsage.toFixed(1) }}%</span>
            </div>
            <div class="resource-row">
              <span class="resource-label">Disk</span>
              <div class="resource-bar-track">
                <div
                  class="resource-bar-fill disk-bar"
                  :style="{ width: broker.diskUsage + '%' }"
                  :class="resourceClass(broker.diskUsage)"
                ></div>
              </div>
              <span class="resource-value">{{ broker.diskUsage.toFixed(1) }}%</span>
            </div>
          </div>

          <div class="partition-section">
            <div class="partition-stat">
              <span class="partition-stat-value">{{ broker.partitionCount }}</span>
              <span class="partition-stat-label">Partitions</span>
            </div>
            <div class="partition-stat">
              <span class="partition-stat-value">{{ broker.leaderCount }}</span>
              <span class="partition-stat-label">Leaders</span>
            </div>
            <div class="partition-stat">
              <span class="partition-stat-value">{{ formatUptime(broker.uptimeSeconds) }}</span>
              <span class="partition-stat-label">Uptime</span>
            </div>
          </div>
        </div>

        <div class="broker-footer">
          <span class="version-tag">{{ broker.version }}</span>
        </div>
      </div>
    </div>

    <div class="distribution-card">
      <h3 class="card-title">Partition Distribution</h3>
      <div class="distribution-chart">
        <div v-for="broker in brokers" :key="broker.id" class="dist-row">
          <span class="dist-label">Broker {{ broker.id }}</span>
          <div class="dist-bar-track">
            <div
              class="dist-bar-leader"
              :style="{ width: distPercent(broker.leaderCount) + '%' }"
            ></div>
            <div
              class="dist-bar-follower"
              :style="{ width: distPercent(broker.partitionCount - broker.leaderCount) + '%' }"
            ></div>
          </div>
          <span class="dist-value">{{ broker.partitionCount }}</span>
        </div>
      </div>
      <div class="dist-legend">
        <span class="legend-item"><span class="legend-dot" style="background: #6366f1"></span>Leader</span>
        <span class="legend-item"><span class="legend-dot" style="background: #22d3ee"></span>Follower</span>
      </div>
    </div>

    <div v-if="!brokers.length" class="empty-state">No brokers found</div>
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { fetchBrokers } from '../api/client'
import type { Broker } from '../types'
import StatusBadge from '../components/StatusBadge.vue'

const brokers = ref<Broker[]>([])

const onlineCount = computed(() => brokers.value.filter((b) => b.status === 'online').length)
const totalPartitions = computed(() => brokers.value.reduce((s, b) => s + b.partitionCount, 0))
const totalLeaders = computed(() => brokers.value.reduce((s, b) => s + b.leaderCount, 0))
const maxPartitions = computed(() => Math.max(...brokers.value.map((b) => b.partitionCount), 1))

function distPercent(count: number): number {
  return (count / maxPartitions.value) * 100
}

function resourceClass(value: number): string {
  if (value > 90) return 'resource-critical'
  if (value > 70) return 'resource-warning'
  return 'resource-ok'
}

function formatUptime(seconds: number): string {
  const days = Math.floor(seconds / 86400)
  const hours = Math.floor((seconds % 86400) / 3600)
  if (days > 0) return `${days}d ${hours}h`
  const minutes = Math.floor((seconds % 3600) / 60)
  return `${hours}h ${minutes}m`
}

onMounted(async () => {
  try {
    brokers.value = await fetchBrokers()
  } catch {
    brokers.value = []
  }
})
</script>

<style scoped>
.brokers-view {
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.brokers-stats {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 12px;
}
.mini-stat {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 10px;
  padding: 14px 18px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.mini-stat-value {
  font-size: 1.25rem;
  font-weight: 700;
  color: #e2e8f0;
  font-variant-numeric: tabular-nums;
}
.mini-stat-label { font-size: 0.75rem; color: #64748b; }
.brokers-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(360px, 1fr));
  gap: 16px;
}
.broker-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  overflow: hidden;
  transition: border-color 0.15s;
}
.broker-card:hover { border-color: #2d2d3f; }
.broker-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  padding: 20px 20px 0;
}
.broker-id {
  font-size: 1rem;
  font-weight: 700;
  color: #e2e8f0;
}
.broker-host {
  font-size: 0.8125rem;
  color: #64748b;
  font-family: 'JetBrains Mono', monospace;
  margin-top: 2px;
}
.broker-badges {
  display: flex;
  gap: 8px;
  align-items: center;
}
.role-badge {
  padding: 3px 10px;
  border-radius: 9999px;
  font-size: 0.6875rem;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.05em;
}
.role-badge.leader {
  background: rgba(99, 102, 241, 0.15);
  color: #6366f1;
}
.role-badge.follower {
  background: rgba(34, 211, 238, 0.15);
  color: #22d3ee;
}
.broker-metrics {
  padding: 20px;
}
.resource-section {
  display: flex;
  flex-direction: column;
  gap: 10px;
  margin-bottom: 16px;
}
.resource-row {
  display: flex;
  align-items: center;
  gap: 12px;
}
.resource-label {
  font-size: 0.75rem;
  color: #64748b;
  width: 52px;
}
.resource-bar-track {
  flex: 1;
  height: 6px;
  background: rgba(30, 30, 46, 0.8);
  border-radius: 3px;
  overflow: hidden;
}
.resource-bar-fill {
  height: 100%;
  border-radius: 3px;
  transition: width 0.3s ease;
}
.resource-ok { background: #10b981; }
.resource-warning { background: #f59e0b; }
.resource-critical { background: #ef4444; }
.resource-value {
  font-size: 0.75rem;
  color: #94a3b8;
  width: 44px;
  text-align: right;
  font-variant-numeric: tabular-nums;
}
.partition-section {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 12px;
  padding-top: 16px;
  border-top: 1px solid #1e1e2e;
}
.partition-stat {
  text-align: center;
}
.partition-stat-value {
  display: block;
  font-size: 1.125rem;
  font-weight: 700;
  color: #e2e8f0;
}
.partition-stat-label {
  display: block;
  font-size: 0.6875rem;
  color: #475569;
  margin-top: 2px;
}
.broker-footer {
  padding: 12px 20px;
  border-top: 1px solid #1e1e2e;
}
.version-tag {
  font-size: 0.75rem;
  color: #475569;
  font-family: 'JetBrains Mono', monospace;
}
.distribution-card {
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
.distribution-chart {
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.dist-row {
  display: flex;
  align-items: center;
  gap: 12px;
}
.dist-label {
  font-size: 0.8125rem;
  color: #64748b;
  width: 80px;
  flex-shrink: 0;
}
.dist-bar-track {
  flex: 1;
  height: 24px;
  background: rgba(30, 30, 46, 0.5);
  border-radius: 4px;
  overflow: hidden;
  display: flex;
}
.dist-bar-leader {
  height: 100%;
  background: #6366f1;
  transition: width 0.3s;
}
.dist-bar-follower {
  height: 100%;
  background: #22d3ee;
  transition: width 0.3s;
}
.dist-value {
  font-size: 0.8125rem;
  color: #94a3b8;
  width: 40px;
  text-align: right;
  font-variant-numeric: tabular-nums;
}
.dist-legend {
  display: flex;
  gap: 20px;
  margin-top: 12px;
  justify-content: center;
}
.legend-item {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 0.75rem;
  color: #64748b;
}
.legend-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
}
.empty-state {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 48px;
  color: #475569;
  font-size: 0.875rem;
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
}
</style>
