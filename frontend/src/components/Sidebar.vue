<template>
  <aside class="sidebar">
    <div class="logo">
      <div class="logo-icon">
        <svg viewBox="0 0 32 32" width="28" height="28">
          <rect x="2" y="2" width="12" height="12" rx="2" fill="#6366f1" />
          <rect x="18" y="2" width="12" height="12" rx="2" fill="#22d3ee" />
          <rect x="2" y="18" width="12" height="12" rx="2" fill="#22d3ee" />
          <rect x="18" y="18" width="12" height="12" rx="2" fill="#6366f1" />
        </svg>
      </div>
      <span class="logo-text">NexusMQ</span>
    </div>

    <nav class="nav-links">
      <router-link to="/" class="nav-item" exact-active-class="active">
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2">
          <rect x="3" y="3" width="7" height="7" rx="1" />
          <rect x="14" y="3" width="7" height="7" rx="1" />
          <rect x="3" y="14" width="7" height="7" rx="1" />
          <rect x="14" y="14" width="7" height="7" rx="1" />
        </svg>
        <span>Dashboard</span>
      </router-link>

      <router-link to="/topics" class="nav-item" active-class="active">
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2">
          <path d="M4 6h16M4 12h16M4 18h16" />
        </svg>
        <span>Topics</span>
      </router-link>

      <router-link to="/consumers" class="nav-item" active-class="active">
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2">
          <path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2" />
          <circle cx="9" cy="7" r="4" />
          <path d="M23 21v-2a4 4 0 0 0-3-3.87" />
          <path d="M16 3.13a4 4 0 0 1 0 7.75" />
        </svg>
        <span>Consumers</span>
      </router-link>

      <router-link to="/brokers" class="nav-item" active-class="active">
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2">
          <rect x="2" y="2" width="20" height="8" rx="2" />
          <rect x="2" y="14" width="20" height="8" rx="2" />
          <circle cx="6" cy="6" r="1" fill="currentColor" />
          <circle cx="6" cy="18" r="1" fill="currentColor" />
        </svg>
        <span>Brokers</span>
      </router-link>

      <router-link to="/dlq" class="nav-item" active-class="active">
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2">
          <path d="M3 6h18l-2 13H5L3 6z" />
          <path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" />
          <line x1="10" y1="11" x2="10" y2="15" />
          <line x1="14" y1="11" x2="14" y2="15" />
        </svg>
        <span>Dead Letters</span>
      </router-link>
    </nav>

    <div class="sidebar-footer">
      <div class="version">v0.1.0</div>
    </div>
  </aside>
</template>

<script setup lang="ts">
</script>

<style scoped>
.sidebar {
  width: 240px;
  min-height: 100vh;
  background: #0f0f17;
  border-right: 1px solid #1e1e2e;
  display: flex;
  flex-direction: column;
  padding: 0;
}
.logo {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 20px 20px 28px;
  border-bottom: 1px solid #1e1e2e;
}
.logo-text {
  font-size: 1.25rem;
  font-weight: 700;
  color: #e2e8f0;
  letter-spacing: -0.025em;
}
.nav-links {
  display: flex;
  flex-direction: column;
  padding: 12px 8px;
  gap: 2px;
  flex: 1;
}
.nav-item {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 10px 16px;
  border-radius: 8px;
  color: #94a3b8;
  text-decoration: none;
  font-size: 0.875rem;
  font-weight: 500;
  transition: all 0.15s ease;
}
.nav-item:hover {
  background: #1e1e2e;
  color: #e2e8f0;
}
.nav-item.active {
  background: rgba(99, 102, 241, 0.15);
  color: #6366f1;
}
.sidebar-footer {
  padding: 16px 20px;
  border-top: 1px solid #1e1e2e;
}
.version {
  font-size: 0.75rem;
  color: #475569;
}
</style>
