<template>
  <div class="topics-view">
    <div class="view-header">
      <div class="header-left">
        <input
          v-model="searchQuery"
          class="search-input"
          placeholder="Search topics..."
        />
      </div>
      <button class="btn btn-primary" @click="showCreateDialog = true">
        <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2">
          <line x1="12" y1="5" x2="12" y2="19" />
          <line x1="5" y1="12" x2="19" y2="12" />
        </svg>
        Create Topic
      </button>
    </div>

    <div class="topics-stats">
      <div class="mini-stat">
        <span class="mini-stat-value">{{ topicsStore.topics.length }}</span>
        <span class="mini-stat-label">Total Topics</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ topicsStore.totalPartitions }}</span>
        <span class="mini-stat-label">Total Partitions</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ formatNumber(topicsStore.totalMessages) }}</span>
        <span class="mini-stat-label">Total Messages</span>
      </div>
      <div class="mini-stat">
        <span class="mini-stat-value">{{ formatRate(topicsStore.totalThroughput) }}</span>
        <span class="mini-stat-label">Combined Throughput</span>
      </div>
    </div>

    <div class="table-card">
      <table class="data-table">
        <thead>
          <tr>
            <th>Topic Name</th>
            <th>Partitions</th>
            <th>Replication</th>
            <th>Messages</th>
            <th>Throughput In</th>
            <th>Throughput Out</th>
            <th>Retention</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="topic in filteredTopics"
            :key="topic.name"
            class="clickable-row"
            @click="goToTopic(topic.name)"
          >
            <td class="mono topic-name">{{ topic.name }}</td>
            <td>{{ topic.partitionCount }}</td>
            <td>{{ topic.replicationFactor }}</td>
            <td>{{ formatNumber(topic.totalMessages) }}</td>
            <td class="throughput-in">{{ formatRate(topic.throughputIn) }}</td>
            <td class="throughput-out">{{ formatRate(topic.throughputOut) }}</td>
            <td>{{ formatRetention(topic.retentionMs) }}</td>
            <td @click.stop>
              <button class="icon-btn delete-btn" @click="confirmDelete(topic.name)" title="Delete topic">
                <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2">
                  <polyline points="3 6 5 6 21 6" />
                  <path d="M19 6l-2 14H7L5 6" />
                  <path d="M10 11v6" />
                  <path d="M14 11v6" />
                </svg>
              </button>
            </td>
          </tr>
          <tr v-if="!filteredTopics.length">
            <td colspan="8" class="empty-row">
              {{ searchQuery ? 'No topics match your search' : 'No topics found' }}
            </td>
          </tr>
        </tbody>
      </table>
    </div>

    <CreateTopicDialog
      :visible="showCreateDialog"
      :loading="topicsStore.loading"
      @close="showCreateDialog = false"
      @submit="handleCreateTopic"
    />

    <Teleport to="body">
      <div v-if="deleteTarget" class="dialog-overlay" @click.self="deleteTarget = null">
        <div class="confirm-dialog">
          <h3 class="confirm-title">Delete Topic</h3>
          <p class="confirm-message">
            Are you sure you want to delete <strong>{{ deleteTarget }}</strong>?
            This action cannot be undone.
          </p>
          <div class="confirm-actions">
            <button class="btn btn-secondary" @click="deleteTarget = null">Cancel</button>
            <button class="btn btn-danger" @click="handleDelete">Delete</button>
          </div>
        </div>
      </div>
    </Teleport>
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { useTopicsStore } from '../stores/topics'
import type { CreateTopicRequest } from '../types'
import CreateTopicDialog from '../components/CreateTopicDialog.vue'

const router = useRouter()
const topicsStore = useTopicsStore()
const searchQuery = ref('')
const showCreateDialog = ref(false)
const deleteTarget = ref<string | null>(null)

const filteredTopics = computed(() => {
  const q = searchQuery.value.toLowerCase()
  if (!q) return topicsStore.topics
  return topicsStore.topics.filter((t) => t.name.toLowerCase().includes(q))
})

function goToTopic(name: string) {
  router.push(`/topics/${name}`)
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
  if (hours >= 168) return (hours / 168).toFixed(0) + 'w'
  if (hours >= 24) return (hours / 24).toFixed(0) + 'd'
  return hours.toFixed(0) + 'h'
}

function confirmDelete(name: string) {
  deleteTarget.value = name
}

async function handleDelete() {
  if (!deleteTarget.value) return
  try {
    await topicsStore.removeTopic(deleteTarget.value)
  } finally {
    deleteTarget.value = null
  }
}

async function handleCreateTopic(data: CreateTopicRequest) {
  await topicsStore.addTopic(data)
  showCreateDialog.value = false
}

onMounted(() => {
  topicsStore.loadTopics()
})
</script>

<style scoped>
.topics-view {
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
.search-input:focus {
  border-color: #6366f1;
}
.search-input::placeholder {
  color: #475569;
}
.btn {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 10px 20px;
  border-radius: 8px;
  font-size: 0.875rem;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
  border: none;
}
.btn-primary { background: #6366f1; color: white; }
.btn-primary:hover { background: #5558e6; }
.btn-secondary { background: #1e1e2e; color: #94a3b8; }
.btn-secondary:hover { background: #2d2d3f; color: #e2e8f0; }
.btn-danger { background: #ef4444; color: white; }
.btn-danger:hover { background: #dc2626; }
.topics-stats {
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
.mini-stat-label {
  font-size: 0.75rem;
  color: #64748b;
}
.table-card {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 12px;
  overflow: hidden;
}
.data-table {
  width: 100%;
  border-collapse: collapse;
}
.data-table th {
  text-align: left;
  padding: 12px 16px;
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  background: rgba(15, 15, 23, 0.5);
  border-bottom: 1px solid #1e1e2e;
}
.data-table td {
  padding: 12px 16px;
  font-size: 0.8125rem;
  color: #94a3b8;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.clickable-row {
  cursor: pointer;
  transition: background 0.1s;
}
.clickable-row:hover td {
  background: rgba(99, 102, 241, 0.04);
}
.mono {
  font-family: 'JetBrains Mono', 'Fira Code', monospace;
}
.topic-name {
  color: #6366f1;
  font-weight: 500;
}
.throughput-in { color: #22d3ee; }
.throughput-out { color: #6366f1; }
.empty-row {
  text-align: center;
  color: #475569;
  padding: 32px 16px;
}
.icon-btn {
  background: none;
  border: 1px solid transparent;
  border-radius: 6px;
  padding: 6px;
  cursor: pointer;
  color: #64748b;
  transition: all 0.15s;
}
.delete-btn:hover {
  color: #ef4444;
  background: rgba(239, 68, 68, 0.1);
  border-color: rgba(239, 68, 68, 0.2);
}
.dialog-overlay {
  position: fixed;
  inset: 0;
  background: rgba(0, 0, 0, 0.7);
  display: flex;
  align-items: center;
  justify-content: center;
  z-index: 1000;
  backdrop-filter: blur(4px);
}
.confirm-dialog {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 16px;
  padding: 24px;
  width: 420px;
  max-width: 90vw;
}
.confirm-title {
  font-size: 1.125rem;
  font-weight: 600;
  color: #e2e8f0;
  margin: 0 0 12px;
}
.confirm-message {
  font-size: 0.875rem;
  color: #94a3b8;
  line-height: 1.5;
  margin: 0 0 20px;
}
.confirm-message strong {
  color: #e2e8f0;
}
.confirm-actions {
  display: flex;
  justify-content: flex-end;
  gap: 12px;
}
</style>
