<template>
  <Teleport to="body">
    <div v-if="visible" class="dialog-overlay" @click.self="$emit('close')">
      <div class="dialog">
        <div class="dialog-header">
          <h2 class="dialog-title">Create Topic</h2>
          <button class="close-btn" @click="$emit('close')">&times;</button>
        </div>
        <form class="dialog-body" @submit.prevent="handleSubmit">
          <div class="form-group">
            <label class="form-label">Topic Name</label>
            <input
              v-model="form.name"
              class="form-input"
              placeholder="my-topic"
              required
              pattern="[a-zA-Z0-9._-]+"
            />
            <span class="form-hint">Alphanumeric, dots, hyphens, underscores only</span>
          </div>
          <div class="form-row">
            <div class="form-group">
              <label class="form-label">Partitions</label>
              <input
                v-model.number="form.partitions"
                type="number"
                class="form-input"
                min="1"
                max="256"
                required
              />
            </div>
            <div class="form-group">
              <label class="form-label">Replication Factor</label>
              <input
                v-model.number="form.replicationFactor"
                type="number"
                class="form-input"
                min="1"
                max="5"
                required
              />
            </div>
          </div>
          <div class="form-group">
            <label class="form-label">Retention (hours)</label>
            <input
              v-model.number="retentionHours"
              type="number"
              class="form-input"
              min="1"
              max="8760"
            />
          </div>
          <div class="dialog-footer">
            <button type="button" class="btn btn-secondary" @click="$emit('close')">Cancel</button>
            <button type="submit" class="btn btn-primary" :disabled="loading">
              {{ loading ? 'Creating...' : 'Create Topic' }}
            </button>
          </div>
        </form>
      </div>
    </div>
  </Teleport>
</template>

<script setup lang="ts">
import { ref, reactive, computed } from 'vue'
import type { CreateTopicRequest } from '../types'

defineProps<{
  visible: boolean
  loading?: boolean
}>()

const emit = defineEmits<{
  close: []
  submit: [data: CreateTopicRequest]
}>()

const retentionHours = ref(168)

const form = reactive({
  name: '',
  partitions: 6,
  replicationFactor: 3,
})

const submitData = computed<CreateTopicRequest>(() => ({
  name: form.name,
  partitions: form.partitions,
  replicationFactor: form.replicationFactor,
  retentionMs: retentionHours.value * 3600000,
}))

function handleSubmit() {
  emit('submit', submitData.value)
}
</script>

<style scoped>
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
.dialog {
  background: #12121a;
  border: 1px solid #1e1e2e;
  border-radius: 16px;
  width: 480px;
  max-width: 90vw;
}
.dialog-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 20px 24px;
  border-bottom: 1px solid #1e1e2e;
}
.dialog-title {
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
  padding: 0;
  line-height: 1;
}
.close-btn:hover { color: #e2e8f0; }
.dialog-body {
  padding: 24px;
}
.form-group {
  margin-bottom: 16px;
}
.form-label {
  display: block;
  font-size: 0.8125rem;
  font-weight: 500;
  color: #94a3b8;
  margin-bottom: 6px;
}
.form-input {
  width: 100%;
  padding: 10px 14px;
  background: #0a0a0f;
  border: 1px solid #1e1e2e;
  border-radius: 8px;
  color: #e2e8f0;
  font-size: 0.875rem;
  outline: none;
  transition: border-color 0.15s;
  box-sizing: border-box;
}
.form-input:focus {
  border-color: #6366f1;
}
.form-hint {
  display: block;
  font-size: 0.75rem;
  color: #475569;
  margin-top: 4px;
}
.form-row {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 16px;
}
.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: 12px;
  margin-top: 24px;
}
.btn {
  padding: 10px 20px;
  border-radius: 8px;
  font-size: 0.875rem;
  font-weight: 500;
  cursor: pointer;
  transition: all 0.15s;
  border: none;
}
.btn-secondary {
  background: #1e1e2e;
  color: #94a3b8;
}
.btn-secondary:hover {
  background: #2d2d3f;
  color: #e2e8f0;
}
.btn-primary {
  background: #6366f1;
  color: white;
}
.btn-primary:hover {
  background: #5558e6;
}
.btn-primary:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}
</style>
