<template>
  <div class="app-layout">
    <Sidebar />
    <div class="main-area">
      <header class="top-bar">
        <div class="top-bar-left">
          <h1 class="page-title">{{ currentPageTitle }}</h1>
        </div>
        <div class="top-bar-right">
          <div class="cluster-indicator">
            <span class="cluster-dot" :style="{ background: clusterStore.getStateColor() }"></span>
            <span class="cluster-label">
              {{ clusterStore.status?.state || 'connecting' }}
            </span>
          </div>
          <div class="metrics-live">
            <span class="live-dot"></span>
            <span class="live-value">
              {{ formatRate(clusterStore.status?.messagesPerSec || 0) }}
            </span>
          </div>
          <div class="broker-count">
            <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2">
              <rect x="2" y="2" width="20" height="8" rx="2" />
              <rect x="2" y="14" width="20" height="8" rx="2" />
            </svg>
            <span>{{ clusterStore.status?.onlineBrokers || 0 }}/{{ clusterStore.status?.totalBrokers || 0 }}</span>
          </div>
        </div>
      </header>
      <main class="content">
        <router-view />
      </main>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted } from 'vue'
import { useRoute } from 'vue-router'
import Sidebar from './components/Sidebar.vue'
import { useClusterStore } from './stores/cluster'
import { useMetricsStore } from './stores/metrics'

const route = useRoute()
const clusterStore = useClusterStore()
const metricsStore = useMetricsStore()

const pageTitles: Record<string, string> = {
  dashboard: 'Dashboard',
  topics: 'Topics',
  'topic-detail': 'Topic Detail',
  consumers: 'Consumer Groups',
  brokers: 'Brokers',
  dlq: 'Dead Letter Queue',
}

const currentPageTitle = computed(() => {
  const name = route.name as string
  return pageTitles[name] || 'Dashboard'
})

function formatRate(value: number): string {
  if (value >= 1000000) return (value / 1000000).toFixed(1) + 'M/s'
  if (value >= 1000) return (value / 1000).toFixed(1) + 'K/s'
  return value.toFixed(0) + ' msg/s'
}

let pollInterval: number

onMounted(() => {
  clusterStore.loadStatus()
  metricsStore.startLiveUpdates()
  pollInterval = window.setInterval(() => {
    clusterStore.loadStatus()
  }, 15000)
})

onUnmounted(() => {
  clearInterval(pollInterval)
  metricsStore.stopLiveUpdates()
})
</script>

<style>
* {
  margin: 0;
  padding: 0;
  box-sizing: border-box;
}

body {
  font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
  background: #0a0a0f;
  color: #e2e8f0;
  -webkit-font-smoothing: antialiased;
  -moz-osx-font-smoothing: grayscale;
}

::-webkit-scrollbar {
  width: 6px;
  height: 6px;
}

::-webkit-scrollbar-track {
  background: #0a0a0f;
}

::-webkit-scrollbar-thumb {
  background: #1e1e2e;
  border-radius: 3px;
}

::-webkit-scrollbar-thumb:hover {
  background: #2d2d3f;
}
</style>

<style scoped>
.app-layout {
  display: flex;
  min-height: 100vh;
}

.main-area {
  flex: 1;
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.top-bar {
  height: 56px;
  background: #0f0f17;
  border-bottom: 1px solid #1e1e2e;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 24px;
  flex-shrink: 0;
}

.page-title {
  font-size: 1rem;
  font-weight: 600;
  color: #e2e8f0;
}

.top-bar-right {
  display: flex;
  align-items: center;
  gap: 20px;
}

.cluster-indicator {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 14px;
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 9999px;
  font-size: 0.8125rem;
  font-weight: 500;
}

.cluster-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  animation: pulse 2s infinite;
}

.cluster-label {
  color: #94a3b8;
  text-transform: capitalize;
}

.metrics-live {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 0.8125rem;
  color: #22d3ee;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

.live-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: #22d3ee;
  animation: pulse 1.5s infinite;
}

.broker-count {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 0.8125rem;
  color: #94a3b8;
}

.content {
  flex: 1;
  padding: 24px;
  overflow-y: auto;
}

@keyframes pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.4; }
}
</style>
