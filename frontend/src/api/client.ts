import axios from 'axios'
import type {
  Broker,
  Topic,
  ConsumerGroup,
  MetricsSnapshot,
  ThroughputData,
  LatencyData,
  ClusterStatus,
  DLQMessage,
  CreateTopicRequest,
} from '../types'

const api = axios.create({
  baseURL: '/api',
  timeout: 10000,
  headers: {
    'Content-Type': 'application/json',
  },
})

api.interceptors.response.use(
  (response) => response,
  (error) => {
    console.error(`API Error: ${error.response?.status} ${error.config?.url}`)
    return Promise.reject(error)
  }
)

export async function fetchBrokers(): Promise<Broker[]> {
  const { data } = await api.get<Broker[]>('/brokers')
  return data
}

export async function fetchBroker(id: string): Promise<Broker> {
  const { data } = await api.get<Broker>(`/brokers/${id}`)
  return data
}

export async function fetchTopics(): Promise<Topic[]> {
  const { data } = await api.get<Topic[]>('/topics')
  return data
}

export async function fetchTopic(name: string): Promise<Topic> {
  const { data } = await api.get<Topic>(`/topics/${name}`)
  return data
}

export async function createTopic(req: CreateTopicRequest): Promise<Topic> {
  const { data } = await api.post<Topic>('/topics', req)
  return data
}

export async function deleteTopic(name: string): Promise<void> {
  await api.delete(`/topics/${name}`)
}

export async function fetchConsumerGroups(): Promise<ConsumerGroup[]> {
  const { data } = await api.get<ConsumerGroup[]>('/consumers')
  return data
}

export async function fetchConsumerGroup(groupId: string): Promise<ConsumerGroup> {
  const { data } = await api.get<ConsumerGroup>(`/consumers/${groupId}`)
  return data
}

export async function fetchConsumerLag(groupId: string): Promise<Record<number, number>> {
  const { data } = await api.get<Record<number, number>>(`/consumers/${groupId}/lag`)
  return data
}

export async function fetchMetrics(): Promise<MetricsSnapshot> {
  const { data } = await api.get<MetricsSnapshot>('/metrics')
  return data
}

export async function fetchThroughput(minutes: number = 30): Promise<ThroughputData> {
  const { data } = await api.get<ThroughputData>('/metrics/throughput', {
    params: { minutes },
  })
  return data
}

export async function fetchLatency(minutes: number = 30): Promise<LatencyData> {
  const { data } = await api.get<LatencyData>('/metrics/latency', {
    params: { minutes },
  })
  return data
}

export async function fetchClusterStatus(): Promise<ClusterStatus> {
  const { data } = await api.get<ClusterStatus>('/cluster/status')
  return data
}

export async function fetchDLQ(topic?: string): Promise<DLQMessage[]> {
  const { data } = await api.get<DLQMessage[]>('/dlq', {
    params: topic ? { topic } : {},
  })
  return data
}

export async function redriveDLQ(messageIds: string[]): Promise<void> {
  await api.post('/dlq/redrive', { messageIds })
}

export async function purgeDLQ(messageIds: string[]): Promise<void> {
  await api.post('/dlq/purge', { messageIds })
}

export function connectMetricsWebSocket(
  onMessage: (data: MetricsSnapshot) => void,
  onError?: (error: Event) => void
): WebSocket {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  const ws = new WebSocket(`${protocol}//${window.location.host}/ws/metrics`)

  ws.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data) as MetricsSnapshot
      onMessage(data)
    } catch (e) {
      console.error('Failed to parse WebSocket message', e)
    }
  }

  ws.onerror = (event) => {
    if (onError) onError(event)
  }

  ws.onclose = () => {
    setTimeout(() => {
      connectMetricsWebSocket(onMessage, onError)
    }, 5000)
  }

  return ws
}

export default api
