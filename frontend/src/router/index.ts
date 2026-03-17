import { createRouter, createWebHistory } from 'vue-router'

const router = createRouter({
  history: createWebHistory(),
  routes: [
    {
      path: '/',
      name: 'dashboard',
      component: () => import('../views/DashboardView.vue'),
    },
    {
      path: '/topics',
      name: 'topics',
      component: () => import('../views/TopicsView.vue'),
    },
    {
      path: '/topics/:name',
      name: 'topic-detail',
      component: () => import('../views/TopicDetailView.vue'),
      props: true,
    },
    {
      path: '/consumers',
      name: 'consumers',
      component: () => import('../views/ConsumersView.vue'),
    },
    {
      path: '/brokers',
      name: 'brokers',
      component: () => import('../views/BrokersView.vue'),
    },
    {
      path: '/dlq',
      name: 'dlq',
      component: () => import('../views/DLQView.vue'),
    },
  ],
})

export default router
