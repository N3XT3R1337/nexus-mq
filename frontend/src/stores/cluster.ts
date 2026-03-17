import { defineStore } from 'pinia'
import { ref } from 'vue'
import type { ClusterStatus, Alert } from '../types'
import { fetchClusterStatus } from '../api/client'

export const useClusterStore = defineStore('cluster', () => {
  const status = ref<ClusterStatus | null>(null)
  const loading = ref(false)
  const error = ref<string | null>(null)
  const alerts = ref<Alert[]>([])

  async function loadStatus() {
    loading.value = true
    error.value = null
    try {
      status.value = await fetchClusterStatus()
      alerts.value = status.value.alerts || []
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch cluster status'
    } finally {
      loading.value = false
    }
  }

  function updateFromWebSocket(snapshot: any) {
    if (status.value) {
      status.value.messagesPerSec = snapshot.messagesInPerSec
      status.value.bytesPerSec = snapshot.bytesInPerSec
      status.value.totalBrokers = snapshot.totalBrokers
      status.value.totalTopics = snapshot.totalTopics
      status.value.totalPartitions = snapshot.totalPartitions
    }
  }

  function getStateColor(): string {
    if (!status.value) return '#6b7280'
    switch (status.value.state) {
      case 'healthy': return '#10b981'
      case 'degraded': return '#f59e0b'
      case 'critical': return '#ef4444'
      default: return '#6b7280'
    }
  }

  return {
    status,
    loading,
    error,
    alerts,
    loadStatus,
    updateFromWebSocket,
    getStateColor,
  }
})
