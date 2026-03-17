<template>
  <div class="dashboard">
    <div class="overview-cards">
      <div class="stat-card">
        <div class="stat-icon brokers-icon">
          <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2">
            <rect x="2" y="2" width="20" height="8" rx="2" />
            <rect x="2" y="14" width="20" height="8" rx="2" />
          </svg>
        </div>
        <div class="stat-info">
          <div class="stat-value">{{ clusterStore.status?.onlineBrokers || 0 }}</div>
          <div class="stat-label">Active Brokers</div>
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-icon topics-icon">
          <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2">
            <path d="M4 6h16M4 12h16M4 18h16" />
          </svg>
        </div>
        <div class="stat-info">
          <div class="stat-value">{{ clusterStore.status?.totalTopics || 0 }}</div>
          <div class="stat-label">Topics</div>
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-icon partitions-icon">
          <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2">
            <rect x="3" y="3" width="7" height="7" rx="1" />
            <rect x="14" y="3" width="7" height="7" rx="1" />
            <rect x="3" y="14" width="7" height="7" rx="1" />
            <rect x="14" y="14" width="7" height="7" rx="1" />
          </svg>
        </div>
        <div class="stat-info">
          <div class="stat-value">{{ clusterStore.status?.totalPartitions || 0 }}</div>
          <div class="stat-label">Partitions</div>
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-icon throughput-icon">
          <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2">
            <polyline points="22 12 18 12 15 21 9 3 6 12 2 12" />
          </svg>
        </div>
        <div class="stat-info">
          <div class="stat-value">{{ formatRate(clusterStore.status?.messagesPerSec || 0) }}</div>
          <div class="stat-label">Messages/sec</div>
        </div>
      </div>
    </div>

    <div class="charts-row">
      <div class="chart-card">
        <div class="chart-header">
          <h3 class="chart-title">Throughput</h3>
          <div class="chart-legend">
            <span class="legend-item"><span class="legend-dot" style="background: #6366f1"></span>In</span>
            <span class="legend-item"><span class="legend-dot" style="background: #22d3ee"></span>Out</span>
          </div>
        </div>
        <div class="chart-body">
          <Line v-if="throughputChartData" :data="throughputChartData" :options="lineChartOptions" />
          <div v-else class="chart-placeholder">Loading throughput data...</div>
        </div>
      </div>
      <div class="chart-card">
        <div class="chart-header">
          <h3 class="chart-title">Latency</h3>
          <div class="chart-legend">
            <span class="legend-item"><span class="legend-dot" style="background: #10b981"></span>p50</span>
            <span class="legend-item"><span class="legend-dot" style="background: #f59e0b"></span>p95</span>
            <span class="legend-item"><span class="legend-dot" style="background: #ef4444"></span>p99</span>
          </div>
        </div>
        <div class="chart-body">
          <Line v-if="latencyChartData" :data="latencyChartData" :options="lineChartOptions" />
          <div v-else class="chart-placeholder">Loading latency data...</div>
        </div>
      </div>
    </div>

    <div class="bottom-row">
      <div class="consumer-lag-card">
        <div class="section-header">
          <h3 class="section-title">Consumer Lag Summary</h3>
        </div>
        <div class="lag-table-wrapper">
          <table class="data-table">
            <thead>
              <tr>
                <th>Consumer Group</th>
                <th>Topic</th>
                <th>State</th>
                <th>Total Lag</th>
                <th>Members</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="group in consumerGroups" :key="group.groupId">
                <td class="mono">{{ group.groupId }}</td>
                <td class="mono">{{ group.topicName }}</td>
                <td><StatusBadge :status="group.state" /></td>
                <td :class="lagClass(group.totalLag)">{{ group.totalLag.toLocaleString() }}</td>
                <td>{{ group.members.length }}</td>
              </tr>
              <tr v-if="!consumerGroups.length">
                <td colspan="5" class="empty-row">No consumer groups found</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
      <div class="alerts-card">
        <div class="section-header">
          <h3 class="section-title">Recent Alerts</h3>
          <span class="alert-count" v-if="clusterStore.alerts.length">{{ clusterStore.alerts.length }}</span>
        </div>
        <div class="alerts-list">
          <div v-for="alert in clusterStore.alerts.slice(0, 8)" :key="alert.id" class="alert-item" :class="alert.severity">
            <div class="alert-severity-dot"></div>
            <div class="alert-content">
              <div class="alert-message">{{ alert.message }}</div>
              <div class="alert-meta">{{ alert.source }} &middot; {{ formatTime(alert.timestamp) }}</div>
            </div>
          </div>
          <div v-if="!clusterStore.alerts.length" class="no-alerts">
            No active alerts
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { onMounted, computed, ref } from 'vue'
import { Line } from 'vue-chartjs'
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  Tooltip,
  Legend,
  Filler,
} from 'chart.js'
import { useClusterStore } from '../stores/cluster'
import { useMetricsStore } from '../stores/metrics'
import { fetchConsumerGroups } from '../api/client'
import type { ConsumerGroup } from '../types'
import StatusBadge from '../components/StatusBadge.vue'

ChartJS.register(CategoryScale, LinearScale, PointElement, LineElement, Tooltip, Legend, Filler)

const clusterStore = useClusterStore()
const metricsStore = useMetricsStore()
const consumerGroups = ref<ConsumerGroup[]>([])

const lineChartOptions = {
  responsive: true,
  maintainAspectRatio: false,
  interaction: { intersect: false, mode: 'index' as const },
  plugins: {
    legend: { display: false },
    tooltip: {
      backgroundColor: '#1e1e2e',
      titleColor: '#e2e8f0',
      bodyColor: '#94a3b8',
      borderColor: '#2d2d3f',
      borderWidth: 1,
      cornerRadius: 8,
      padding: 12,
    },
  },
  scales: {
    x: {
      grid: { color: 'rgba(148, 163, 184, 0.05)' },
      ticks: { color: '#475569', font: { size: 10 }, maxTicksLimit: 8 },
    },
    y: {
      grid: { color: 'rgba(148, 163, 184, 0.05)' },
      ticks: { color: '#475569', font: { size: 10 } },
    },
  },
  elements: {
    point: { radius: 0, hoverRadius: 4 },
    line: { tension: 0.3, borderWidth: 2 },
  },
}

const throughputChartData = computed(() => {
  const data = metricsStore.throughput
  if (!data) return null
  return {
    labels: data.timestamps.map((t) => new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })),
    datasets: [
      {
        label: 'Messages In',
        data: data.messagesIn,
        borderColor: '#6366f1',
        backgroundColor: 'rgba(99, 102, 241, 0.1)',
        fill: true,
      },
      {
        label: 'Messages Out',
        data: data.messagesOut,
        borderColor: '#22d3ee',
        backgroundColor: 'rgba(34, 211, 238, 0.1)',
        fill: true,
      },
    ],
  }
})

const latencyChartData = computed(() => {
  const data = metricsStore.latency
  if (!data) return null
  return {
    labels: data.timestamps.map((t) => new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })),
    datasets: [
      { label: 'p50', data: data.p50, borderColor: '#10b981', backgroundColor: 'transparent', fill: false },
      { label: 'p95', data: data.p95, borderColor: '#f59e0b', backgroundColor: 'transparent', fill: false },
      { label: 'p99', data: data.p99, borderColor: '#ef4444', backgroundColor: 'transparent', fill: false },
    ],
  }
})

function formatRate(value: number): string {
  if (value >= 1000000) return (value / 1000000).toFixed(1) + 'M'
  if (value >= 1000) return (value / 1000).toFixed(1) + 'K'
  return value.toFixed(0)
}

function formatTime(timestamp: string): string {
  return new Date(timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
}

function lagClass(lag: number): string {
  if (lag > 10000) return 'lag-critical'
  if (lag > 1000) return 'lag-warning'
  return 'lag-ok'
}

onMounted(async () => {
  await Promise.all([
    metricsStore.loadThroughput(),
    metricsStore.loadLatency(),
    metricsStore.loadMetrics(),
  ])
  try {
    consumerGroups.value = await fetchConsumerGroups()
  } catch {
    consumerGroups.value = []
  }
})
</script>

<style scoped>
.dashboard {
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.overview-cards {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 16px;
}
.stat-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  padding: 20px;
  display: flex;
  align-items: center;
  gap: 16px;
  transition: border-color 0.2s;
}
.stat-card:hover {
  border-color: #2d2d3f;
}
.stat-icon {
  width: 44px;
  height: 44px;
  border-radius: 10px;
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
}
.brokers-icon { background: rgba(99, 102, 241, 0.15); color: #6366f1; }
.topics-icon { background: rgba(34, 211, 238, 0.15); color: #22d3ee; }
.partitions-icon { background: rgba(16, 185, 129, 0.15); color: #10b981; }
.throughput-icon { background: rgba(245, 158, 11, 0.15); color: #f59e0b; }
.stat-value {
  font-size: 1.5rem;
  font-weight: 700;
  color: #e2e8f0;
  letter-spacing: -0.025em;
  font-variant-numeric: tabular-nums;
}
.stat-label {
  font-size: 0.75rem;
  color: #64748b;
  margin-top: 2px;
}
.charts-row {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 16px;
}
.chart-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  padding: 20px;
}
.chart-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
}
.chart-title {
  font-size: 0.875rem;
  font-weight: 600;
  color: #94a3b8;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0;
}
.chart-legend {
  display: flex;
  gap: 16px;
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
.chart-body {
  height: 220px;
}
.chart-placeholder {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 100%;
  color: #475569;
  font-size: 0.875rem;
}
.bottom-row {
  display: grid;
  grid-template-columns: 1.5fr 1fr;
  gap: 16px;
}
.consumer-lag-card, .alerts-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  padding: 20px;
}
.section-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
}
.section-title {
  font-size: 0.875rem;
  font-weight: 600;
  color: #94a3b8;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0;
}
.alert-count {
  background: rgba(239, 68, 68, 0.15);
  color: #ef4444;
  padding: 2px 10px;
  border-radius: 9999px;
  font-size: 0.75rem;
  font-weight: 600;
}
.lag-table-wrapper {
  overflow-x: auto;
}
.data-table {
  width: 100%;
  border-collapse: collapse;
}
.data-table th {
  text-align: left;
  padding: 10px 12px;
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  border-bottom: 1px solid #1e1e2e;
}
.data-table td {
  padding: 10px 12px;
  font-size: 0.8125rem;
  color: #94a3b8;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.data-table tr:hover td {
  background: rgba(99, 102, 241, 0.04);
}
.mono {
  font-family: 'JetBrains Mono', 'Fira Code', monospace;
  font-size: 0.8125rem;
}
.empty-row {
  text-align: center;
  color: #475569;
  padding: 24px 12px;
}
.lag-critical { color: #ef4444; font-weight: 600; }
.lag-warning { color: #f59e0b; font-weight: 600; }
.lag-ok { color: #10b981; }
.alerts-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
  max-height: 320px;
  overflow-y: auto;
}
.alert-item {
  display: flex;
  align-items: flex-start;
  gap: 12px;
  padding: 12px;
  border-radius: 8px;
  background: rgba(30, 30, 46, 0.3);
}
.alert-severity-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  margin-top: 4px;
  flex-shrink: 0;
}
.alert-item.critical .alert-severity-dot { background: #ef4444; }
.alert-item.warning .alert-severity-dot { background: #f59e0b; }
.alert-item.info .alert-severity-dot { background: #6366f1; }
.alert-message {
  font-size: 0.8125rem;
  color: #e2e8f0;
  line-height: 1.4;
}
.alert-meta {
  font-size: 0.75rem;
  color: #475569;
  margin-top: 4px;
}
.no-alerts {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 32px;
  color: #475569;
  font-size: 0.875rem;
}
</style>
