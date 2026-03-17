<template>
  <div class="dlq-view">
    <div class="view-header">
      <div class="header-left">
        <input
          v-model="searchQuery"
          class="search-input"
          placeholder="Filter by topic or error..."
        />
        <span class="message-count">{{ filteredMessages.length }} messages</span>
      </div>
      <div class="header-actions">
        <button
          class="btn btn-secondary"
          :disabled="!selectedIds.length"
          @click="handleRedrive"
        >
          <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2">
            <polyline points="1 4 1 10 7 10" />
            <path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10" />
          </svg>
          Redrive ({{ selectedIds.length }})
        </button>
        <button
          class="btn btn-danger"
          :disabled="!selectedIds.length"
          @click="handlePurge"
        >
          <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2">
            <polyline points="3 6 5 6 21 6" />
            <path d="M19 6l-2 14H7L5 6" />
          </svg>
          Purge ({{ selectedIds.length }})
        </button>
      </div>
    </div>

    <div class="table-card">
      <table class="data-table">
        <thead>
          <tr>
            <th class="checkbox-col">
              <input type="checkbox" :checked="allSelected" @change="toggleSelectAll" class="checkbox" />
            </th>
            <th>ID</th>
            <th>Original Topic</th>
            <th>Partition</th>
            <th>Error Reason</th>
            <th>Retries</th>
            <th>Failed At</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="msg in filteredMessages" :key="msg.id" :class="{ selected: selectedIds.includes(msg.id) }">
            <td class="checkbox-col">
              <input type="checkbox" :checked="selectedIds.includes(msg.id)" @change="toggleSelect(msg.id)" class="checkbox" />
            </td>
            <td class="mono msg-id">{{ msg.id.substring(0, 8) }}</td>
            <td class="mono">{{ msg.originalTopic }}</td>
            <td>P{{ msg.partition }}</td>
            <td class="error-cell">
              <span class="error-text">{{ msg.errorReason }}</span>
            </td>
            <td>
              <span class="retry-badge" :class="retryClass(msg.retryCount)">{{ msg.retryCount }}</span>
            </td>
            <td class="mono">{{ formatTimestamp(msg.failedAt) }}</td>
            <td>
              <div class="action-buttons">
                <button class="icon-btn" title="View payload" @click="viewPayload(msg)">
                  <svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2">
                    <path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z" />
                    <circle cx="12" cy="12" r="3" />
                  </svg>
                </button>
                <button class="icon-btn" title="Redrive" @click="redriveSingle(msg.id)">
                  <svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2">
                    <polyline points="1 4 1 10 7 10" />
                    <path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10" />
                  </svg>
                </button>
              </div>
            </td>
          </tr>
          <tr v-if="!filteredMessages.length">
            <td colspan="8" class="empty-row">No dead letter messages</td>
          </tr>
        </tbody>
      </table>
    </div>

    <Teleport to="body">
      <div v-if="viewingMessage" class="dialog-overlay" @click.self="viewingMessage = null">
        <div class="payload-dialog">
          <div class="payload-header">
            <h3 class="payload-title">Message Payload</h3>
            <button class="close-btn" @click="viewingMessage = null">&times;</button>
          </div>
          <div class="payload-meta">
            <span>ID: {{ viewingMessage.id }}</span>
            <span>Topic: {{ viewingMessage.originalTopic }}</span>
            <span>Partition: {{ viewingMessage.partition }}, Offset: {{ viewingMessage.offset }}</span>
          </div>
          <div class="payload-headers" v-if="Object.keys(viewingMessage.headers).length">
            <h4>Headers</h4>
            <div class="header-row" v-for="(val, key) in viewingMessage.headers" :key="key">
              <span class="header-key">{{ key }}</span>
              <span class="header-val">{{ val }}</span>
            </div>
          </div>
          <pre class="payload-body">{{ viewingMessage.payload }}</pre>
        </div>
      </div>
    </Teleport>
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { fetchDLQ, redriveDLQ, purgeDLQ } from '../api/client'
import type { DLQMessage } from '../types'

const messages = ref<DLQMessage[]>([])
const searchQuery = ref('')
const selectedIds = ref<string[]>([])
const viewingMessage = ref<DLQMessage | null>(null)

const filteredMessages = computed(() => {
  const q = searchQuery.value.toLowerCase()
  if (!q) return messages.value
  return messages.value.filter(
    (m) => m.originalTopic.toLowerCase().includes(q) || m.errorReason.toLowerCase().includes(q)
  )
})

const allSelected = computed(() =>
  filteredMessages.value.length > 0 && filteredMessages.value.every((m) => selectedIds.value.includes(m.id))
)

function toggleSelectAll() {
  if (allSelected.value) {
    selectedIds.value = []
  } else {
    selectedIds.value = filteredMessages.value.map((m) => m.id)
  }
}

function toggleSelect(id: string) {
  const idx = selectedIds.value.indexOf(id)
  if (idx >= 0) {
    selectedIds.value.splice(idx, 1)
  } else {
    selectedIds.value.push(id)
  }
}

function viewPayload(msg: DLQMessage) {
  viewingMessage.value = msg
}

async function redriveSingle(id: string) {
  await redriveDLQ([id])
  messages.value = messages.value.filter((m) => m.id !== id)
  selectedIds.value = selectedIds.value.filter((i) => i !== id)
}

async function handleRedrive() {
  await redriveDLQ(selectedIds.value)
  messages.value = messages.value.filter((m) => !selectedIds.value.includes(m.id))
  selectedIds.value = []
}

async function handlePurge() {
  await purgeDLQ(selectedIds.value)
  messages.value = messages.value.filter((m) => !selectedIds.value.includes(m.id))
  selectedIds.value = []
}

function formatTimestamp(ts: string): string {
  const d = new Date(ts)
  return d.toLocaleString(undefined, {
    month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit',
  })
}

function retryClass(count: number): string {
  if (count >= 5) return 'retry-high'
  if (count >= 3) return 'retry-medium'
  return 'retry-low'
}

onMounted(async () => {
  try {
    messages.value = await fetchDLQ()
  } catch {
    messages.value = []
  }
})
</script>

<style scoped>
.dlq-view {
  display: flex;
  flex-direction: column;
  gap: 20px;
}
.view-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.header-left {
  display: flex;
  align-items: center;
  gap: 16px;
}
.search-input {
  width: 300px;
  padding: 10px 16px;
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 8px;
  color: #e2e8f0;
  font-size: 0.875rem;
  outline: none;
}
.search-input:focus { border-color: #6366f1; }
.search-input::placeholder { color: #475569; }
.message-count { font-size: 0.8125rem; color: #64748b; }
.header-actions {
  display: flex;
  gap: 10px;
}
.btn {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 10px 18px;
  border-radius: 8px;
  font-size: 0.8125rem;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
  border: none;
}
.btn:disabled { opacity: 0.4; cursor: not-allowed; }
.btn-secondary { background: #1e1e2e; color: #94a3b8; }
.btn-secondary:hover:not(:disabled) { background: #2d2d3f; color: #e2e8f0; }
.btn-danger { background: rgba(239, 68, 68, 0.15); color: #ef4444; }
.btn-danger:hover:not(:disabled) { background: rgba(239, 68, 68, 0.25); }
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
  padding: 12px 14px;
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  background: rgba(15, 15, 23, 0.5);
  border-bottom: 1px solid #1e1e2e;
}
.data-table td {
  padding: 10px 14px;
  font-size: 0.8125rem;
  color: #94a3b8;
  border-bottom: 1px solid rgba(30, 30, 46, 0.5);
}
.data-table tr.selected td { background: rgba(99, 102, 241, 0.06); }
.data-table tr:hover td { background: rgba(99, 102, 241, 0.04); }
.checkbox-col { width: 40px; }
.checkbox {
  appearance: none;
  width: 16px;
  height: 16px;
  border: 1px solid #2d2d3f;
  border-radius: 4px;
  background: #0a0a0f;
  cursor: pointer;
  position: relative;
}
.checkbox:checked {
  background: #6366f1;
  border-color: #6366f1;
}
.checkbox:checked::after {
  content: '';
  position: absolute;
  left: 4px;
  top: 1px;
  width: 5px;
  height: 9px;
  border: solid white;
  border-width: 0 2px 2px 0;
  transform: rotate(45deg);
}
.mono { font-family: 'JetBrains Mono', monospace; }
.msg-id { color: #6366f1; }
.error-cell { max-width: 280px; }
.error-text {
  display: block;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: #ef4444;
  font-size: 0.8125rem;
}
.retry-badge {
  display: inline-block;
  padding: 2px 8px;
  border-radius: 9999px;
  font-size: 0.75rem;
  font-weight: 600;
}
.retry-low { background: rgba(16, 185, 129, 0.15); color: #10b981; }
.retry-medium { background: rgba(245, 158, 11, 0.15); color: #f59e0b; }
.retry-high { background: rgba(239, 68, 68, 0.15); color: #ef4444; }
.action-buttons { display: flex; gap: 4px; }
.icon-btn {
  background: none;
  border: 1px solid transparent;
  border-radius: 6px;
  padding: 5px;
  cursor: pointer;
  color: #64748b;
  transition: all 0.15s;
}
.icon-btn:hover {
  color: #e2e8f0;
  background: rgba(99, 102, 241, 0.1);
  border-color: rgba(99, 102, 241, 0.2);
}
.empty-row {
  text-align: center;
  color: #475569;
  padding: 32px 14px;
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
.payload-dialog {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 16px;
  width: 640px;
  max-width: 90vw;
  max-height: 80vh;
  overflow-y: auto;
}
.payload-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 20px 24px;
  border-bottom: 1px solid #1e1e2e;
}
.payload-title {
  font-size: 1.125rem;
  font-weight: 600;
  color: #e2e8f0;
  margin: 0;
}
.close-btn {
  background: none;
  border: none;
  color: #64748b;
  font-size: 1.5rem;
  cursor: pointer;
}
.close-btn:hover { color: #e2e8f0; }
.payload-meta {
  padding: 16px 24px;
  display: flex;
  gap: 20px;
  font-size: 0.8125rem;
  color: #64748b;
  border-bottom: 1px solid #1e1e2e;
}
.payload-headers {
  padding: 16px 24px;
  border-bottom: 1px solid #1e1e2e;
}
.payload-headers h4 {
  font-size: 0.75rem;
  font-weight: 600;
  color: #475569;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin: 0 0 8px;
}
.header-row {
  display: flex;
  gap: 12px;
  padding: 4px 0;
  font-size: 0.8125rem;
}
.header-key { color: #6366f1; font-family: 'JetBrains Mono', monospace; }
.header-val { color: #94a3b8; }
.payload-body {
  padding: 20px 24px;
  margin: 0;
  font-family: 'JetBrains Mono', monospace;
  font-size: 0.8125rem;
  color: #94a3b8;
  white-space: pre-wrap;
  word-break: break-all;
  line-height: 1.6;
}
</style>
