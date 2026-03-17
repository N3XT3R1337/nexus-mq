export interface Broker {
  id: string
  host: string
  port: number
  role: 'leader' | 'follower'
  status: 'online' | 'offline' | 'degraded'
  partitionCount: number
  leaderCount: number
  cpuUsage: number
  memoryUsage: number
  diskUsage: number
  uptimeSeconds: number
  version: string
}

export interface Partition {
  id: number
  topicName: string
  leader: string
  replicas: string[]
  isr: string[]
  startOffset: number
  endOffset: number
  messageCount: number
}

export interface Topic {
  name: string
  partitionCount: number
  replicationFactor: number
  retentionMs: number
  retentionBytes: number
  totalMessages: number
  throughputIn: number
  throughputOut: number
  partitions: Partition[]
  createdAt: string
}

export interface ConsumerMember {
  clientId: string
  host: string
  assignedPartitions: number[]
  lag: number
  lastHeartbeat: string
}

export interface ConsumerGroup {
  groupId: string
  state: 'active' | 'rebalancing' | 'idle' | 'dead'
  protocol: string
  topicName: string
  members: ConsumerMember[]
  totalLag: number
  assignedPartitions: number
}

export interface MetricsSnapshot {
  timestamp: string
  messagesInPerSec: number
  messagesOutPerSec: number
  bytesInPerSec: number
  bytesOutPerSec: number
  activeConnections: number
  totalTopics: number
  totalPartitions: number
  totalBrokers: number
}

export interface ThroughputData {
  timestamps: string[]
  messagesIn: number[]
  messagesOut: number[]
}

export interface LatencyData {
  timestamps: string[]
  p50: number[]
  p95: number[]
  p99: number[]
}

export interface DLQMessage {
  id: string
  originalTopic: string
  partition: number
  offset: number
  errorReason: string
  payload: string
  headers: Record<string, string>
  failedAt: string
  retryCount: number
}

export interface ClusterStatus {
  clusterId: string
  state: 'healthy' | 'degraded' | 'critical'
  totalBrokers: number
  onlineBrokers: number
  totalTopics: number
  totalPartitions: number
  underReplicatedPartitions: number
  offlinePartitions: number
  messagesPerSec: number
  bytesPerSec: number
  alerts: Alert[]
}

export interface Alert {
  id: string
  severity: 'info' | 'warning' | 'critical'
  message: string
  source: string
  timestamp: string
}

export interface CreateTopicRequest {
  name: string
  partitions: number
  replicationFactor: number
  retentionMs: number
}
