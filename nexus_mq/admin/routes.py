import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse

from nexus_mq.admin.schemas import (
    BrokerInfo,
    BrokerList,
    BrokerStatus,
    ClusterNodeStatus,
    ClusterStatus,
    ConsumerGroupInfo,
    ConsumerGroupList,
    ConsumerGroupState,
    ConsumerLag,
    ConsumerMemberInfo,
    DLQBrowseResponse,
    DLQMessage,
    ErrorResponse,
    LatencyMetrics,
    MemberAssignment,
    MetricsSnapshot,
    PartitionInfo,
    PartitionLag,
    PartitionList,
    RedriveRequest,
    RedriveResponse,
    ThroughputMetrics,
    TopicCreate,
    TopicList,
    TopicResponse,
)

router = APIRouter(prefix="/api/v1")

_broker_ref: Any = None
_start_time: float = time.monotonic()


def set_broker_ref(broker: Any) -> None:
    global _broker_ref
    _broker_ref = broker


def get_broker() -> Any:
    if _broker_ref is None:
        raise HTTPException(status_code=503, detail="Broker not initialized")
    return _broker_ref


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _safe_get(obj: Any, attr: str, default: Any = None) -> Any:
    try:
        return getattr(obj, attr, default)
    except Exception:
        return default


def _build_partition_info(topic_name: str, pid: int, broker: Any) -> PartitionInfo:
    topic_mgr = _safe_get(broker, "topic_manager")
    partition = None
    if topic_mgr is not None:
        partitions = _safe_get(topic_mgr, "partitions", {})
        partition = partitions.get((topic_name, pid))

    leader = ""
    replicas: List[str] = []
    isr: List[str] = []
    begin_offset = 0
    end_offset = 0
    size_bytes = 0
    state = "online"

    if partition is not None:
        leader = str(_safe_get(partition, "leader", ""))
        replicas = [str(r) for r in _safe_get(partition, "replicas", [])]
        isr = [str(r) for r in _safe_get(partition, "isr", [])]
        begin_offset = _safe_get(partition, "begin_offset", 0)
        end_offset = _safe_get(partition, "end_offset", 0)
        size_bytes = _safe_get(partition, "size_bytes", 0)
        raw_state = _safe_get(partition, "state")
        if raw_state is not None:
            state = str(raw_state.value) if hasattr(raw_state, "value") else str(raw_state)

    return PartitionInfo(
        partition_id=pid,
        topic=topic_name,
        leader=leader,
        replicas=replicas,
        isr=isr,
        begin_offset=begin_offset,
        end_offset=end_offset,
        size_bytes=size_bytes,
        state=state,
    )


def _build_topic_response(name: str, meta: Any, broker: Any) -> TopicResponse:
    num_partitions = _safe_get(meta, "num_partitions", _safe_get(meta, "partitions", 1))
    replication_factor = _safe_get(meta, "replication_factor", 1)
    config = _safe_get(meta, "config", {})
    if not isinstance(config, dict):
        config = {}
    retention_ms = _safe_get(meta, "retention_ms", 604800000)
    cleanup_policy = _safe_get(meta, "cleanup_policy", "delete")
    created_at = _safe_get(meta, "created_at", _now())

    partition_details = []
    for pid in range(num_partitions):
        partition_details.append(_build_partition_info(name, pid, broker))

    total_messages = sum(p.end_offset - p.begin_offset for p in partition_details)
    total_size = sum(p.size_bytes for p in partition_details)

    return TopicResponse(
        name=name,
        partitions=num_partitions,
        replication_factor=replication_factor,
        config=config,
        retention_ms=retention_ms,
        cleanup_policy=cleanup_policy,
        partition_details=partition_details,
        created_at=created_at,
        message_count=total_messages,
        size_bytes=total_size,
    )


@router.post("/topics", status_code=201, response_model=TopicResponse)
async def create_topic(req: TopicCreate, broker: Any = Depends(get_broker)) -> TopicResponse:
    topic_mgr = _safe_get(broker, "topic_manager")
    if topic_mgr is None:
        raise HTTPException(status_code=503, detail="Topic manager unavailable")

    existing = _safe_get(topic_mgr, "topics", {})
    if req.name in existing:
        raise HTTPException(status_code=409, detail=f"Topic '{req.name}' already exists")

    create_fn = _safe_get(topic_mgr, "create_topic")
    if create_fn is not None and callable(create_fn):
        result = create_fn(
            name=req.name,
            partitions=req.partitions,
            replication_factor=req.replication_factor,
            config=req.config,
        )
        if asyncio.iscoroutine(result):
            result = await result

    meta = existing.get(req.name)
    if meta is None:
        return TopicResponse(
            name=req.name,
            partitions=req.partitions,
            replication_factor=req.replication_factor,
            config=req.config,
            retention_ms=req.retention_ms,
            cleanup_policy=req.cleanup_policy,
            partition_details=[],
            created_at=_now(),
        )

    return _build_topic_response(req.name, meta, broker)


@router.delete("/topics/{name}", status_code=204)
async def delete_topic(name: str, broker: Any = Depends(get_broker)) -> None:
    topic_mgr = _safe_get(broker, "topic_manager")
    if topic_mgr is None:
        raise HTTPException(status_code=503, detail="Topic manager unavailable")

    existing = _safe_get(topic_mgr, "topics", {})
    if name not in existing:
        raise HTTPException(status_code=404, detail=f"Topic '{name}' not found")

    delete_fn = _safe_get(topic_mgr, "delete_topic")
    if delete_fn is not None and callable(delete_fn):
        result = delete_fn(name)
        if asyncio.iscoroutine(result):
            await result


@router.get("/topics", response_model=TopicList)
async def list_topics(broker: Any = Depends(get_broker)) -> TopicList:
    topic_mgr = _safe_get(broker, "topic_manager")
    topics_dict = _safe_get(topic_mgr, "topics", {}) if topic_mgr else {}

    topic_responses = []
    for name, meta in topics_dict.items():
        topic_responses.append(_build_topic_response(name, meta, broker))

    return TopicList(topics=topic_responses, count=len(topic_responses))


@router.get("/topics/{name}", response_model=TopicResponse)
async def describe_topic(name: str, broker: Any = Depends(get_broker)) -> TopicResponse:
    topic_mgr = _safe_get(broker, "topic_manager")
    topics_dict = _safe_get(topic_mgr, "topics", {}) if topic_mgr else {}

    meta = topics_dict.get(name)
    if meta is None:
        raise HTTPException(status_code=404, detail=f"Topic '{name}' not found")

    return _build_topic_response(name, meta, broker)


@router.get("/topics/{name}/partitions", response_model=PartitionList)
async def list_partitions(name: str, broker: Any = Depends(get_broker)) -> PartitionList:
    topic_mgr = _safe_get(broker, "topic_manager")
    topics_dict = _safe_get(topic_mgr, "topics", {}) if topic_mgr else {}

    meta = topics_dict.get(name)
    if meta is None:
        raise HTTPException(status_code=404, detail=f"Topic '{name}' not found")

    num_partitions = _safe_get(meta, "num_partitions", _safe_get(meta, "partitions", 1))
    parts = [_build_partition_info(name, pid, broker) for pid in range(num_partitions)]

    return PartitionList(topic=name, partitions=parts, count=len(parts))


@router.get("/brokers", response_model=BrokerList)
async def list_brokers(broker: Any = Depends(get_broker)) -> BrokerList:
    controller = _safe_get(broker, "controller")
    broker_registry = _safe_get(controller, "brokers", {}) if controller else {}
    controller_id = _safe_get(controller, "controller_id")

    brokers_out: List[BrokerInfo] = []
    for bid, binfo in broker_registry.items():
        status_raw = _safe_get(binfo, "state", _safe_get(binfo, "status", BrokerStatus.ONLINE))
        if hasattr(status_raw, "value"):
            try:
                status = BrokerStatus(status_raw.value)
            except ValueError:
                status = BrokerStatus.ONLINE
        elif isinstance(status_raw, str):
            try:
                status = BrokerStatus(status_raw)
            except ValueError:
                status = BrokerStatus.ONLINE
        else:
            status = BrokerStatus.ONLINE

        brokers_out.append(BrokerInfo(
            broker_id=str(bid),
            host=_safe_get(binfo, "host", ""),
            port=_safe_get(binfo, "port", 0),
            status=status,
            rack=_safe_get(binfo, "rack"),
            version=_safe_get(binfo, "version", ""),
            uptime_seconds=_safe_get(binfo, "uptime_seconds", 0.0),
            partitions_led=_safe_get(binfo, "partitions_led", 0),
            partitions_followed=_safe_get(binfo, "partitions_followed", 0),
            disk_used_bytes=_safe_get(binfo, "disk_used_bytes", 0),
            disk_total_bytes=_safe_get(binfo, "disk_total_bytes", 0),
            connections_active=_safe_get(binfo, "connections_active", 0),
            messages_in_per_sec=_safe_get(binfo, "messages_in_per_sec", 0.0),
            bytes_in_per_sec=_safe_get(binfo, "bytes_in_per_sec", 0.0),
            bytes_out_per_sec=_safe_get(binfo, "bytes_out_per_sec", 0.0),
            last_heartbeat=_safe_get(binfo, "last_heartbeat"),
            is_controller=(str(bid) == str(controller_id)),
        ))

    return BrokerList(
        brokers=brokers_out,
        count=len(brokers_out),
        controller_id=str(controller_id) if controller_id else None,
    )


@router.get("/brokers/{broker_id}", response_model=BrokerInfo)
async def get_broker_detail(broker_id: str, broker: Any = Depends(get_broker)) -> BrokerInfo:
    controller = _safe_get(broker, "controller")
    broker_registry = _safe_get(controller, "brokers", {}) if controller else {}

    binfo = broker_registry.get(broker_id)
    if binfo is None:
        for bid, bi in broker_registry.items():
            if str(bid) == broker_id:
                binfo = bi
                break

    if binfo is None:
        raise HTTPException(status_code=404, detail=f"Broker '{broker_id}' not found")

    controller_id = _safe_get(controller, "controller_id")
    status_raw = _safe_get(binfo, "state", _safe_get(binfo, "status", BrokerStatus.ONLINE))
    if hasattr(status_raw, "value"):
        try:
            status = BrokerStatus(status_raw.value)
        except ValueError:
            status = BrokerStatus.ONLINE
    else:
        status = BrokerStatus.ONLINE

    return BrokerInfo(
        broker_id=broker_id,
        host=_safe_get(binfo, "host", ""),
        port=_safe_get(binfo, "port", 0),
        status=status,
        rack=_safe_get(binfo, "rack"),
        version=_safe_get(binfo, "version", ""),
        uptime_seconds=_safe_get(binfo, "uptime_seconds", 0.0),
        partitions_led=_safe_get(binfo, "partitions_led", 0),
        partitions_followed=_safe_get(binfo, "partitions_followed", 0),
        disk_used_bytes=_safe_get(binfo, "disk_used_bytes", 0),
        disk_total_bytes=_safe_get(binfo, "disk_total_bytes", 0),
        connections_active=_safe_get(binfo, "connections_active", 0),
        messages_in_per_sec=_safe_get(binfo, "messages_in_per_sec", 0.0),
        bytes_in_per_sec=_safe_get(binfo, "bytes_in_per_sec", 0.0),
        bytes_out_per_sec=_safe_get(binfo, "bytes_out_per_sec", 0.0),
        last_heartbeat=_safe_get(binfo, "last_heartbeat"),
        is_controller=(broker_id == str(controller_id)),
    )


@router.get("/consumers", response_model=ConsumerGroupList)
async def list_consumer_groups(broker: Any = Depends(get_broker)) -> ConsumerGroupList:
    group_coordinator = _safe_get(broker, "group_coordinator", _safe_get(broker, "consumer_groups"))
    groups_dict = _safe_get(group_coordinator, "groups", {}) if group_coordinator else {}

    groups_out: List[ConsumerGroupInfo] = []
    for gid, group in groups_dict.items():
        state_raw = _safe_get(group, "state", ConsumerGroupState.EMPTY)
        if hasattr(state_raw, "value"):
            try:
                state = ConsumerGroupState(state_raw.value)
            except ValueError:
                state = ConsumerGroupState.EMPTY
        elif isinstance(state_raw, str):
            try:
                state = ConsumerGroupState(state_raw)
            except ValueError:
                state = ConsumerGroupState.EMPTY
        else:
            state = ConsumerGroupState.EMPTY

        members_raw = _safe_get(group, "members", {})
        member_list = []
        if isinstance(members_raw, dict):
            for mid, m in members_raw.items():
                assigns_raw = _safe_get(m, "assignments", [])
                assigns = []
                for a in assigns_raw:
                    if isinstance(a, dict):
                        assigns.append(MemberAssignment(
                            topic=a.get("topic", ""),
                            partitions=a.get("partitions", []),
                        ))
                    else:
                        assigns.append(MemberAssignment(
                            topic=_safe_get(a, "topic", ""),
                            partitions=_safe_get(a, "partitions", []),
                        ))
                member_list.append(ConsumerMemberInfo(
                    member_id=str(mid),
                    client_id=_safe_get(m, "client_id", ""),
                    host=_safe_get(m, "host", ""),
                    assignments=assigns,
                    last_heartbeat=_safe_get(m, "last_heartbeat"),
                ))

        groups_out.append(ConsumerGroupInfo(
            group_id=str(gid),
            state=state,
            protocol=_safe_get(group, "protocol", "roundrobin"),
            coordinator=_safe_get(group, "coordinator", ""),
            members=member_list,
            member_count=len(member_list),
            topics=_safe_get(group, "subscribed_topics", []),
            created_at=_safe_get(group, "created_at"),
        ))

    return ConsumerGroupList(groups=groups_out, count=len(groups_out))


@router.get("/consumers/{group_id}", response_model=ConsumerGroupInfo)
async def describe_consumer_group(
    group_id: str, broker: Any = Depends(get_broker)
) -> ConsumerGroupInfo:
    group_coordinator = _safe_get(broker, "group_coordinator", _safe_get(broker, "consumer_groups"))
    groups_dict = _safe_get(group_coordinator, "groups", {}) if group_coordinator else {}

    group = groups_dict.get(group_id)
    if group is None:
        raise HTTPException(status_code=404, detail=f"Consumer group '{group_id}' not found")

    state_raw = _safe_get(group, "state", ConsumerGroupState.EMPTY)
    if hasattr(state_raw, "value"):
        try:
            state = ConsumerGroupState(state_raw.value)
        except ValueError:
            state = ConsumerGroupState.EMPTY
    else:
        state = ConsumerGroupState.EMPTY

    members_raw = _safe_get(group, "members", {})
    member_list = []
    if isinstance(members_raw, dict):
        for mid, m in members_raw.items():
            assigns_raw = _safe_get(m, "assignments", [])
            assigns = []
            for a in assigns_raw:
                if isinstance(a, dict):
                    assigns.append(MemberAssignment(
                        topic=a.get("topic", ""),
                        partitions=a.get("partitions", []),
                    ))
                else:
                    assigns.append(MemberAssignment(
                        topic=_safe_get(a, "topic", ""),
                        partitions=_safe_get(a, "partitions", []),
                    ))
            member_list.append(ConsumerMemberInfo(
                member_id=str(mid),
                client_id=_safe_get(m, "client_id", ""),
                host=_safe_get(m, "host", ""),
                assignments=assigns,
                last_heartbeat=_safe_get(m, "last_heartbeat"),
            ))

    return ConsumerGroupInfo(
        group_id=group_id,
        state=state,
        protocol=_safe_get(group, "protocol", "roundrobin"),
        coordinator=_safe_get(group, "coordinator", ""),
        members=member_list,
        member_count=len(member_list),
        topics=_safe_get(group, "subscribed_topics", []),
        created_at=_safe_get(group, "created_at"),
    )


@router.get("/consumers/{group_id}/lag", response_model=ConsumerLag)
async def consumer_lag(group_id: str, broker: Any = Depends(get_broker)) -> ConsumerLag:
    group_coordinator = _safe_get(broker, "group_coordinator", _safe_get(broker, "consumer_groups"))
    groups_dict = _safe_get(group_coordinator, "groups", {}) if group_coordinator else {}

    group = groups_dict.get(group_id)
    if group is None:
        raise HTTPException(status_code=404, detail=f"Consumer group '{group_id}' not found")

    offset_mgr = _safe_get(broker, "offset_manager", _safe_get(group, "offset_manager"))
    committed = _safe_get(offset_mgr, "committed_offsets", {}) if offset_mgr else {}
    group_offsets = committed.get(group_id, {})

    topic_mgr = _safe_get(broker, "topic_manager")
    partitions_map = _safe_get(topic_mgr, "partitions", {}) if topic_mgr else {}

    lag_entries: List[PartitionLag] = []
    total_lag = 0

    for (topic, pid), offset_data in group_offsets.items() if isinstance(group_offsets, dict) else []:
        if isinstance(offset_data, int):
            current_offset = offset_data
        else:
            current_offset = _safe_get(offset_data, "offset", 0)

        partition = partitions_map.get((topic, pid))
        end_offset = _safe_get(partition, "end_offset", current_offset) if partition else current_offset
        lag = max(0, end_offset - current_offset)
        total_lag += lag

        lag_entries.append(PartitionLag(
            topic=topic,
            partition=pid,
            current_offset=current_offset,
            end_offset=end_offset,
            lag=lag,
            consumer_id=None,
            last_commit_time=_safe_get(offset_data, "commit_time") if not isinstance(offset_data, int) else None,
        ))

    return ConsumerLag(group_id=group_id, total_lag=total_lag, partitions=lag_entries)


@router.get("/metrics", response_model=MetricsSnapshot)
async def metrics_snapshot(broker: Any = Depends(get_broker)) -> MetricsSnapshot:
    metrics_collector = _safe_get(broker, "metrics_collector", _safe_get(broker, "metrics"))
    node_id = _safe_get(broker, "node_id", "")
    uptime = time.monotonic() - _start_time

    snapshot = MetricsSnapshot(
        timestamp=_now(),
        broker_id=str(node_id),
        uptime_seconds=uptime,
    )

    if metrics_collector is not None:
        snapshot.messages_in_total = _safe_get(metrics_collector, "messages_in_total", 0)
        snapshot.messages_out_total = _safe_get(metrics_collector, "messages_out_total", 0)
        snapshot.bytes_in_total = _safe_get(metrics_collector, "bytes_in_total", 0)
        snapshot.bytes_out_total = _safe_get(metrics_collector, "bytes_out_total", 0)
        snapshot.active_connections = _safe_get(metrics_collector, "active_connections", 0)
        snapshot.request_rate = _safe_get(metrics_collector, "request_rate", 0.0)
        snapshot.error_rate = _safe_get(metrics_collector, "error_rate", 0.0)

    topic_mgr = _safe_get(broker, "topic_manager")
    if topic_mgr is not None:
        topics_dict = _safe_get(topic_mgr, "topics", {})
        snapshot.topic_count = len(topics_dict)
        total_parts = 0
        for meta in topics_dict.values():
            total_parts += _safe_get(meta, "num_partitions", _safe_get(meta, "partitions", 0))
        snapshot.partition_count = total_parts

    return snapshot


@router.get("/metrics/throughput", response_model=ThroughputMetrics)
async def throughput_metrics(broker: Any = Depends(get_broker)) -> ThroughputMetrics:
    metrics_collector = _safe_get(broker, "metrics_collector", _safe_get(broker, "metrics"))

    result = ThroughputMetrics(timestamp=_now())
    if metrics_collector is not None:
        result.messages_in_per_sec = _safe_get(metrics_collector, "messages_in_per_sec", 0.0)
        result.messages_out_per_sec = _safe_get(metrics_collector, "messages_out_per_sec", 0.0)
        result.bytes_in_per_sec = _safe_get(metrics_collector, "bytes_in_per_sec", 0.0)
        result.bytes_out_per_sec = _safe_get(metrics_collector, "bytes_out_per_sec", 0.0)
        result.requests_per_sec = _safe_get(metrics_collector, "requests_per_sec", 0.0)
        result.produce_requests_per_sec = _safe_get(metrics_collector, "produce_requests_per_sec", 0.0)
        result.fetch_requests_per_sec = _safe_get(metrics_collector, "fetch_requests_per_sec", 0.0)
        result.per_topic = _safe_get(metrics_collector, "per_topic_throughput", {})

    return result


@router.get("/metrics/latency", response_model=LatencyMetrics)
async def latency_metrics(broker: Any = Depends(get_broker)) -> LatencyMetrics:
    metrics_collector = _safe_get(broker, "metrics_collector", _safe_get(broker, "metrics"))

    result = LatencyMetrics(timestamp=_now())
    if metrics_collector is not None:
        for attr in (
            "produce_latency_p50_ms", "produce_latency_p95_ms", "produce_latency_p99_ms",
            "produce_latency_max_ms", "fetch_latency_p50_ms", "fetch_latency_p95_ms",
            "fetch_latency_p99_ms", "fetch_latency_max_ms", "commit_latency_p50_ms",
            "commit_latency_p95_ms", "commit_latency_p99_ms", "request_queue_time_ms",
            "response_send_time_ms", "total_time_p50_ms", "total_time_p95_ms",
            "total_time_p99_ms",
        ):
            val = _safe_get(metrics_collector, attr)
            if val is not None:
                setattr(result, attr, val)

    return result


@router.post("/dlq/{topic}/redrive", response_model=RedriveResponse)
async def redrive_dlq(
    topic: str,
    req: RedriveRequest,
    broker: Any = Depends(get_broker),
) -> RedriveResponse:
    dlq_manager = _safe_get(broker, "dlq_manager", _safe_get(broker, "dlq"))
    if dlq_manager is None:
        raise HTTPException(status_code=503, detail="DLQ manager unavailable")

    dlq_store = _safe_get(dlq_manager, "stores", {})
    if topic not in dlq_store and not _safe_get(dlq_manager, "has_topic", lambda t: False)(topic):
        raise HTTPException(status_code=404, detail=f"No DLQ found for topic '{topic}'")

    redrive_fn = _safe_get(dlq_manager, "redrive")
    if redrive_fn is None or not callable(redrive_fn):
        raise HTTPException(status_code=501, detail="Redrive not supported")

    try:
        result = redrive_fn(
            topic=topic,
            count=req.count,
            filter_reason=req.filter_reason,
            target_topic=req.target_topic,
        )
        if asyncio.iscoroutine(result):
            result = await result
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))

    if isinstance(result, dict):
        return RedriveResponse(
            topic=topic,
            redriven_count=result.get("redriven", 0),
            failed_count=result.get("failed", 0),
            errors=result.get("errors", []),
        )

    return RedriveResponse(
        topic=topic,
        redriven_count=_safe_get(result, "redriven_count", 0),
        failed_count=_safe_get(result, "failed_count", 0),
        errors=_safe_get(result, "errors", []),
    )


@router.get("/dlq/{topic}", response_model=DLQBrowseResponse)
async def browse_dlq(
    topic: str,
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=1000),
    broker: Any = Depends(get_broker),
) -> DLQBrowseResponse:
    dlq_manager = _safe_get(broker, "dlq_manager", _safe_get(broker, "dlq"))
    if dlq_manager is None:
        raise HTTPException(status_code=503, detail="DLQ manager unavailable")

    browse_fn = _safe_get(dlq_manager, "browse")
    messages: List[DLQMessage] = []
    total_count = 0

    if browse_fn is not None and callable(browse_fn):
        try:
            result = browse_fn(topic=topic, offset=offset, limit=limit)
            if asyncio.iscoroutine(result):
                result = await result

            if isinstance(result, dict):
                raw_messages = result.get("messages", [])
                total_count = result.get("total_count", len(raw_messages))
            else:
                raw_messages = _safe_get(result, "messages", [])
                total_count = _safe_get(result, "total_count", len(raw_messages))

            for msg in raw_messages:
                if isinstance(msg, dict):
                    messages.append(DLQMessage(
                        message_id=msg.get("message_id", ""),
                        original_topic=msg.get("original_topic", topic),
                        original_partition=msg.get("original_partition", 0),
                        original_offset=msg.get("original_offset", 0),
                        key=msg.get("key"),
                        value=msg.get("value", ""),
                        headers=msg.get("headers", {}),
                        error_reason=msg.get("error_reason", ""),
                        retry_count=msg.get("retry_count", 0),
                        first_failure_at=msg.get("first_failure_at", _now()),
                        last_failure_at=msg.get("last_failure_at", _now()),
                        size_bytes=msg.get("size_bytes", 0),
                    ))
                else:
                    messages.append(DLQMessage(
                        message_id=_safe_get(msg, "message_id", ""),
                        original_topic=_safe_get(msg, "original_topic", topic),
                        original_partition=_safe_get(msg, "original_partition", 0),
                        original_offset=_safe_get(msg, "original_offset", 0),
                        key=_safe_get(msg, "key"),
                        value=_safe_get(msg, "value", ""),
                        headers=_safe_get(msg, "headers", {}),
                        error_reason=_safe_get(msg, "error_reason", ""),
                        retry_count=_safe_get(msg, "retry_count", 0),
                        first_failure_at=_safe_get(msg, "first_failure_at", _now()),
                        last_failure_at=_safe_get(msg, "last_failure_at", _now()),
                        size_bytes=_safe_get(msg, "size_bytes", 0),
                    ))
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    has_more = (offset + limit) < total_count

    return DLQBrowseResponse(
        topic=topic,
        messages=messages,
        total_count=total_count,
        offset=offset,
        limit=limit,
        has_more=has_more,
    )


@router.get("/cluster/status", response_model=ClusterStatus)
async def cluster_status(broker: Any = Depends(get_broker)) -> ClusterStatus:
    controller = _safe_get(broker, "controller")
    broker_registry = _safe_get(controller, "brokers", {}) if controller else {}
    controller_id = _safe_get(controller, "controller_id")
    cluster_name = _safe_get(broker, "cluster_name", "nexus-default")
    cluster_id = _safe_get(broker, "cluster_id", "")

    nodes: List[ClusterNodeStatus] = []
    online_count = 0

    for bid, binfo in broker_registry.items():
        status_raw = _safe_get(binfo, "state", _safe_get(binfo, "status", "online"))
        if hasattr(status_raw, "value"):
            status_str = status_raw.value
        else:
            status_str = str(status_raw)
        try:
            status = BrokerStatus(status_str)
        except ValueError:
            status = BrokerStatus.ONLINE

        if status == BrokerStatus.ONLINE:
            online_count += 1

        nodes.append(ClusterNodeStatus(
            node_id=str(bid),
            host=_safe_get(binfo, "host", ""),
            port=_safe_get(binfo, "port", 0),
            status=status,
            is_controller=(str(bid) == str(controller_id)),
            uptime_seconds=_safe_get(binfo, "uptime_seconds", 0.0),
            last_seen=_safe_get(binfo, "last_heartbeat"),
        ))

    topic_mgr = _safe_get(broker, "topic_manager")
    topics_dict = _safe_get(topic_mgr, "topics", {}) if topic_mgr else {}
    total_partitions = 0
    under_replicated = 0
    offline_partitions = 0

    for name, meta in topics_dict.items():
        num_parts = _safe_get(meta, "num_partitions", _safe_get(meta, "partitions", 0))
        total_partitions += num_parts
        replication_factor = _safe_get(meta, "replication_factor", 1)

        partitions_map = _safe_get(topic_mgr, "partitions", {})
        for pid in range(num_parts):
            part = partitions_map.get((name, pid))
            if part is not None:
                isr = _safe_get(part, "isr", [])
                if len(isr) < replication_factor:
                    under_replicated += 1
                leader = _safe_get(part, "leader")
                if leader is None or leader == "":
                    offline_partitions += 1

    if offline_partitions > 0:
        cluster_health = "critical"
    elif under_replicated > 0:
        cluster_health = "degraded"
    elif online_count < len(nodes):
        cluster_health = "degraded"
    else:
        cluster_health = "healthy"

    return ClusterStatus(
        cluster_name=cluster_name,
        cluster_id=str(cluster_id),
        status=cluster_health,
        controller_id=str(controller_id) if controller_id else None,
        nodes=nodes,
        node_count=len(nodes),
        online_count=online_count,
        topic_count=len(topics_dict),
        total_partitions=total_partitions,
        under_replicated=under_replicated,
        offline_partitions=offline_partitions,
        version=_safe_get(broker, "version", ""),
        started_at=_safe_get(broker, "started_at"),
    )
