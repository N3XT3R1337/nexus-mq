import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import type { Topic, CreateTopicRequest } from '../types'
import { fetchTopics, fetchTopic, createTopic, deleteTopic } from '../api/client'

export const useTopicsStore = defineStore('topics', () => {
  const topics = ref<Topic[]>([])
  const currentTopic = ref<Topic | null>(null)
  const loading = ref(false)
  const error = ref<string | null>(null)

  const totalMessages = computed(() =>
    topics.value.reduce((sum, t) => sum + t.totalMessages, 0)
  )

  const totalPartitions = computed(() =>
    topics.value.reduce((sum, t) => sum + t.partitionCount, 0)
  )

  const totalThroughput = computed(() =>
    topics.value.reduce((sum, t) => sum + t.throughputIn, 0)
  )

  async function loadTopics() {
    loading.value = true
    error.value = null
    try {
      topics.value = await fetchTopics()
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch topics'
    } finally {
      loading.value = false
    }
  }

  async function loadTopic(name: string) {
    loading.value = true
    error.value = null
    try {
      currentTopic.value = await fetchTopic(name)
    } catch (e: any) {
      error.value = e.message || 'Failed to fetch topic'
    } finally {
      loading.value = false
    }
  }

  async function addTopic(req: CreateTopicRequest) {
    loading.value = true
    error.value = null
    try {
      const topic = await createTopic(req)
      topics.value.push(topic)
      return topic
    } catch (e: any) {
      error.value = e.message || 'Failed to create topic'
      throw e
    } finally {
      loading.value = false
    }
  }

  async function removeTopic(name: string) {
    loading.value = true
    error.value = null
    try {
      await deleteTopic(name)
      topics.value = topics.value.filter((t) => t.name !== name)
    } catch (e: any) {
      error.value = e.message || 'Failed to delete topic'
      throw e
    } finally {
      loading.value = false
    }
  }

  return {
    topics,
    currentTopic,
    loading,
    error,
    totalMessages,
    totalPartitions,
    totalThroughput,
    loadTopics,
    loadTopic,
    addTopic,
    removeTopic,
  }
})
