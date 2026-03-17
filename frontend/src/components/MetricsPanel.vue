<template>
  <div class="metrics-panel">
    <div class="panel-header">
      <h3 class="panel-title">{{ title }}</h3>
      <span v-if="subtitle" class="panel-subtitle">{{ subtitle }}</span>
    </div>
    <div class="metrics-grid">
      <div v-for="metric in metrics" :key="metric.label" class="metric-item">
        <div class="metric-value" :style="{ color: metric.color || '#e2e8f0' }">
          {{ formatValue(metric.value, metric.format) }}
        </div>
        <div class="metric-label">{{ metric.label }}</div>
        <div v-if="metric.change !== undefined" class="metric-change" :class="metric.change >= 0 ? 'positive' : 'negative'">
          {{ metric.change >= 0 ? '+' : '' }}{{ metric.change.toFixed(1) }}%
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
interface Metric {
  label: string
  value: number
  format?: 'number' | 'bytes' | 'percent' | 'rate'
  color?: string
  change?: number
}

defineProps<{
  title: string
  subtitle?: string
  metrics: Metric[]
}>()

function formatValue(value: number, format?: string): string {
  switch (format) {
    case 'bytes':
      if (value >= 1073741824) return (value / 1073741824).toFixed(1) + ' GB'
      if (value >= 1048576) return (value / 1048576).toFixed(1) + ' MB'
      if (value >= 1024) return (value / 1024).toFixed(1) + ' KB'
      return value + ' B'
    case 'percent':
      return value.toFixed(1) + '%'
    case 'rate':
      if (value >= 1000000) return (value / 1000000).toFixed(1) + 'M/s'
      if (value >= 1000) return (value / 1000).toFixed(1) + 'K/s'
      return value.toFixed(0) + '/s'
    default:
      if (value >= 1000000) return (value / 1000000).toFixed(1) + 'M'
      if (value >= 1000) return (value / 1000).toFixed(1) + 'K'
      return value.toLocaleString()
  }
}
</script>

<style scoped>
.metrics-panel {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  padding: 20px;
}
.panel-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 16px;
}
.panel-title {
  font-size: 0.875rem;
  font-weight: 600;
  color: #94a3b8;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0;
}
.panel-subtitle {
  font-size: 0.75rem;
  color: #475569;
}
.metrics-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
  gap: 16px;
}
.metric-item {
  text-align: center;
}
.metric-value {
  font-size: 1.5rem;
  font-weight: 700;
  letter-spacing: -0.025em;
}
.metric-label {
  font-size: 0.75rem;
  color: #64748b;
  margin-top: 4px;
}
.metric-change {
  font-size: 0.75rem;
  font-weight: 600;
  margin-top: 2px;
}
.positive { color: #10b981; }
.negative { color: #ef4444; }
</style>
