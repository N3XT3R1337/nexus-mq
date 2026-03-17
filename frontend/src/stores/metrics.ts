import { defineStore } from 'pinia'
import { ref } from 'vue'
import type { MetricsSnapshot, ThroughputData, LatencyData } from '../types'
import { fetchMetrics, fetchThroughput, fetchLatency, connectMetricsWebSocket } from '../api/client'

export const useMetricsStore = defineStore('metrics', () => {
  const current = ref<MetricsSnapshot | null>(null)
  const throughput = ref<ThroughputData | null>(null)
  const latency = ref<LatencyData | null>(null)
  const loading = ref(false)
  const error = ref<string | null>(null)
  const history = ref<MetricsSnapshot[]>([])
  let ws: WebSocket | null = null

  async function loadMetrics() {
    loading.value = true
    error.value = null
    try {
      current.value = await fetchMetrics()
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch metrics'
    } finally {
      loading.value = false
    }
  }

  async function loadThroughput(minutes: number = 30) {
    try {
      throughput.value = await fetchThroughput(minutes)
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch throughput'
    }
  }

  async function loadLatency(minutes: number = 30) {
    try {
      latency.value = await fetchLatency(minutes)
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch latency'
    }
  }

  function startLiveUpdates() {
    if (ws) return
    ws = connectMetricsWebSocket(
      (snapshot) => {
        current.value = snapshot
        history.value.push(snapshot)
        if (history.value.length > 120) {
          history.value.shift()
        }
      },
      () => {
        error.value = 'WebSocket connection failed'
      }
    )
  }

  function stopLiveUpdates() {
    if (ws) {
      ws.close()
      ws = null
    }
  }

  return {
    current,
    throughput,
    latency,
    loading,
    error,
    history,
    loadMetrics,
    loadThroughput,
    loadLatency,
    startLiveUpdates,
    stopLiveUpdates,
  }
})
