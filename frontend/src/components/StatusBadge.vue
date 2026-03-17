<template>
  <span class="status-badge" :class="status">
    <span class="dot"></span>
    <span class="label">{{ displayLabel }}</span>
  </span>
</template>

<script setup lang="ts">
import { computed } from 'vue'

const props = defineProps<{
  status: string
  label?: string
}>()

const displayLabel = computed(() => {
  if (props.label) return props.label
  return props.status.charAt(0).toUpperCase() + props.status.slice(1)
})
</script>

<style scoped>
.status-badge {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 12px;
  border-radius: 9999px;
  font-size: 0.75rem;
  font-weight: 600;
  letter-spacing: 0.025em;
}
.dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  animation: pulse 2s infinite;
}
.healthy, .online, .active {
  background: rgba(16, 185, 129, 0.15);
  color: #10b981;
}
.healthy .dot, .online .dot, .active .dot {
  background: #10b981;
}
.degraded, .rebalancing, .idle {
  background: rgba(245, 158, 11, 0.15);
  color: #f59e0b;
}
.degraded .dot, .rebalancing .dot, .idle .dot {
  background: #f59e0b;
}
.critical, .offline, .dead {
  background: rgba(239, 68, 68, 0.15);
  color: #ef4444;
}
.critical .dot, .offline .dot, .dead .dot {
  background: #ef4444;
}
@keyframes pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.5; }
}
</style>
