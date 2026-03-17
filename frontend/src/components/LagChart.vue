<template>
  <div class="lag-chart-container">
    <div class="chart-header">
      <h3 class="chart-title">{{ title }}</h3>
      <div class="chart-actions">
        <button
          v-for="range in timeRanges"
          :key="range.value"
          class="range-btn"
          :class="{ active: selectedRange === range.value }"
          @click="selectedRange = range.value; $emit('rangeChange', range.value)"
        >
          {{ range.label }}
        </button>
      </div>
    </div>
    <div class="chart-wrapper">
      <Bar v-if="chartData" :data="chartData" :options="chartOptions" />
      <div v-else class="no-data">No lag data available</div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, computed } from 'vue'
import { Bar } from 'vue-chartjs'
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  BarElement,
  Tooltip,
  Legend,
} from 'chart.js'

ChartJS.register(CategoryScale, LinearScale, BarElement, Tooltip, Legend)

const props = defineProps<{
  title: string
  labels: string[]
  data: number[]
}>()

defineEmits<{
  rangeChange: [value: number]
}>()

const selectedRange = ref(30)
const timeRanges = [
  { label: '15m', value: 15 },
  { label: '30m', value: 30 },
  { label: '1h', value: 60 },
  { label: '6h', value: 360 },
]

const chartData = computed(() => {
  if (!props.labels.length) return null
  return {
    labels: props.labels,
    datasets: [
      {
        label: 'Consumer Lag',
        data: props.data,
        backgroundColor: props.data.map((v) =>
          v > 10000 ? 'rgba(239, 68, 68, 0.7)' :
          v > 1000 ? 'rgba(245, 158, 11, 0.7)' :
          'rgba(99, 102, 241, 0.7)'
        ),
        borderRadius: 4,
        borderSkipped: false,
      },
    ],
  }
})

const chartOptions = {
  responsive: true,
  maintainAspectRatio: false,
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
      ticks: { color: '#64748b', font: { size: 11 } },
    },
    y: {
      grid: { color: 'rgba(148, 163, 184, 0.05)' },
      ticks: { color: '#64748b', font: { size: 11 } },
    },
  },
}
</script>

<style scoped>
.lag-chart-container {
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
.chart-actions {
  display: flex;
  gap: 4px;
}
.range-btn {
  padding: 4px 10px;
  border: 1px solid #1e1e2e;
  border-radius: 6px;
  background: transparent;
  color: #64748b;
  font-size: 0.75rem;
  cursor: pointer;
  transition: all 0.15s ease;
}
.range-btn:hover {
  border-color: #6366f1;
  color: #e2e8f0;
}
.range-btn.active {
  background: rgba(99, 102, 241, 0.15);
  border-color: #6366f1;
  color: #6366f1;
}
.chart-wrapper {
  height: 240px;
}
.no-data {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 100%;
  color: #475569;
  font-size: 0.875rem;
}
</style>
