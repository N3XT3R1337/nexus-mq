<template>
  <div class="consumers-view">
    <div class="view-header">
      <input
        v-model="searchQuery"
        class="search-input"
        placeholder="Search consumer groups..."
      />
    </div>

    <div class="consumers-stats">
      <div class="mini-stat">
        <span class="mini-stat-value">{{ groups.length }}</span>
        <span class="mini-stat-label">Total Groups</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ activeCount }}</span>
        <span class="mini-stat-label">Active</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ totalMembers }}</span>
        <span class="mini-stat-label">Total Members</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ formatNumber(totalLag) }}</span>
        <span class="mini-stat-label">Total Lag</span>
      </div>
    </div>

    <div class="groups-list">
      <div
        v-for="group in filteredGroups"
        :key="group.groupId"
        class="group-card"
        :class="{ expanded: expandedGroup === group.groupId }"
        @click="toggleGroup(group.groupId)"
      >
        <div class="group-header">
          <div class="group-info">
            <div class="group-name">{{ group.groupId }}</div>
            <div class="group-topic">
              <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2">
                <path d="M4 6h16M4 12h16M4 18h16" />
              </svg>
              {{ group.topicName }}
            </div>
          </div>
          <div class="group-metrics">
            <StatusBadge :status="group.state" />
            <div class="group-lag" :class="lagClass(group.totalLag)">
              {{ formatNumber(group.totalLag) }} lag
            </div>
            <div class="group-members-count">{{ group.members.length }} members</div>
            <svg
              class="expand-icon"
              :class="{ rotated: expandedGroup === group.groupId }"
              viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"
            >
              <polyline points="6 9 12 15 18 9" />
            </svg>
          </div>
        </div>

        <div v-if="expandedGroup === group.groupId" class="group-details" @click.stop>
          <div class="members-section">
            <h4 class="detail-title">Members</h4>
            <table class="detail-table">
              <thead>
                <tr>
                  <th>Client ID</th>
                  <th>Host</th>
                  <th>Assigned Partitions</th>
                  <th>Lag</th>
                  <th>Last Heartbeat</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="member in group.members" :key="member.clientId">
                  <td class="mono">{{ member.clientId }}</td>
                  <td class="mono">{{ member.host }}</td>
                  <td>
                    <span v-for="p in member.assignedPartitions" :key="p" class="partition-tag">P{{ p }}</span>
                  </td>
                  <td :class="lagClass(member.lag)">{{ member.lag.toLocaleString() }}</td>
                  <td>{{ formatTime(member.lastHeartbeat) }}</td>
                </tr>
              </tbody>
            </table>
          </div>

          <div class="lag-section">
            <h4 class="detail-title">Partition Lag</h4>
            <LagChart
              :title="'Lag by Partition'"
              :labels="lagLabels(group)"
              :data="lagData(group)"
            />
          </div>
        </div>
      </div>

      <div v-if="!filteredGroups.length" class="empty-state">
        {{ searchQuery ? 'No groups match your search' : 'No consumer groups found' }}
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { fetchConsumerGroups } from '../api/client'
import type { ConsumerGroup } from '../types'
import StatusBadge from '../components/StatusBadge.vue'
import LagChart from '../components/LagChart.vue'

const groups = ref<ConsumerGroup[]>([])
const searchQuery = ref('')
const expandedGroup = ref<string | null>(null)

const filteredGroups = computed(() => {
  const q = searchQuery.value.toLowerCase()
  if (!q) return groups.value
  return groups.value.filter(
    (g) => g.groupId.toLowerCase().includes(q) || g.topicName.toLowerCase().includes(q)
  )
})

const activeCount = computed(() => groups.value.filter((g) => g.state === 'active').length)
const totalMembers = computed(() => groups.value.reduce((sum, g) => sum + g.members.length, 0))
const totalLag = computed(() => groups.value.reduce((sum, g) => sum + g.totalLag, 0))

function toggleGroup(id: string) {
  expandedGroup.value = expandedGroup.value === id ? null : id
}

function formatNumber(n: number): string {
  if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M'
  if (n >= 1000) return (n / 1000).toFixed(1) + 'K'
  return n.toLocaleString()
}

function formatTime(timestamp: string): string {
  return new Date(timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })
}

function lagClass(lag: number): string {
  if (lag > 10000) return 'lag-critical'
  if (lag > 1000) return 'lag-warning'
  return 'lag-ok'
}

function lagLabels(group: ConsumerGroup): string[] {
  return group.members.flatMap((m) => m.assignedPartitions.map((p) => `P${p}`))
}

function lagData(group: ConsumerGroup): number[] {
  const perPartition: number[] = []
  for (const member of group.members) {
    const lagPerPartition = member.lag / Math.max(member.assignedPartitions.length, 1)
    for (let i = 0; i < member.assignedPartitions.length; i++) {
      perPartition.push(Math.round(lagPerPartition))
    }
  }
  return perPartition
}

onMounted(async () => {
  try {
    groups.value = await fetchConsumerGroups()
  } catch {
    groups.value = []
  }
})
</script>

<style scoped>
.consumers-view {
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.view-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.search-input {
  width: 320px;
  padding: 10px 16px;
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 8px;
  color: #e2e8f0;
  font-size: 0.875rem;
  outline: none;
  transition: border-color 0.15s;
}
.search-input:focus { border-color: #6366f1; }
.search-input::placeholder { color: #475569; }
.consumers-stats {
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
.groups-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.group-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  overflow: hidden;
  cursor: pointer;
  transition: border-color 0.15s;
}
.group-card:hover { border-color: #2d2d3f; }
.group-card.expanded { border-color: #6366f1; }
.group-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 16px 20px;
}
.group-name {
  font-size: 0.9375rem;
  font-weight: 600;
  color: #e2e8f0;
  font-family: 'JetBrains Mono', monospace;
}
.group-topic {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 0.8125rem;
  color: #64748b;
  margin-top: 4px;
}
.group-metrics {
  display: flex;
  align-items: center;
  gap: 16px;
}
.group-lag {
  font-size: 0.8125rem;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}
.group-members-count {
  font-size: 0.8125rem;
  color: #64748b;
}
.expand-icon {
  transition: transform 0.2s;
  color: #475569;
}
.expand-icon.rotated { transform: rotate(180deg); }
.lag-critical { color: #ef4444; }
.lag-warning { color: #f59e0b; }
.lag-ok { color: #10b981; }
.group-details {
  border-top: 1px solid #1e1e2e;
  padding: 20px;
  cursor: default;
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.detail-title {
  font-size: 0.8125rem;
  font-weight: 600;
  color: #94a3b8;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0 0 12px;
}
.detail-table {
  width: 100%;
  border-collapse: collapse;
}
.detail-table th {
  text-align: left;
  padding: 8px 12px;
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  border-bottom: 1px solid #1e1e2e;
}
.detail-table td {
  padding: 8px 12px;
  font-size: 0.8125rem;
  color: #94a3b8;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.mono { font-family: 'JetBrains Mono', monospace; }
.partition-tag {
  display: inline-block;
  background: rgba(99, 102, 241, 0.15);
  color: #6366f1;
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 0.6875rem;
  margin-right: 4px;
  font-weight: 600;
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
