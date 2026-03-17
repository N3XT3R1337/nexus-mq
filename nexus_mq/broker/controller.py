import asyncio
import time
import logging
from dataclasses import dataclass, field
from enum import IntEnum, auto
from typing import Optional, Dict, List, Set, Any, Tuple

from nexus_mq.broker.partition import Partition, PartitionRole, PartitionState
from nexus_mq.broker.topic import TopicManager, TopicConfig, TopicMetadata
from nexus_mq.broker.replication import ReplicationManager

logger = logging.getLogger(__name__)

CONTROLLER_HEARTBEAT_INTERVAL = 5.0
BROKER_SESSION_TIMEOUT_MS = 30000
LEADER_ELECTION_TIMEOUT = 10.0
PARTITION_REBALANCE_INTERVAL = 60.0


class BrokerState(IntEnum):
    STARTING = auto()
    ONLINE = auto()
    SHUTTING_DOWN = auto()
    OFFLINE = auto()
    FENCED = auto()


@dataclass
class BrokerInfo:
    broker_id: int
    host: str
    port: int
    state: BrokerState = BrokerState.STARTING
    last_heartbeat: float = field(default_factory=time.time)
    rack: str = ""
    epoch: int = 0
    leader_partitions: int = 0
    follower_partitions: int = 0
    registered_at: float = field(default_factory=time.time)

    @property
    def is_alive(self) -> bool:
        return self.state in (BrokerState.ONLINE, BrokerState.STARTING)

    @property
    def idle_time_ms(self) -> float:
        return (time.time() - self.last_heartbeat) * 1000


@dataclass
class PartitionAssignment:
    topic: str
    partition_id: int
    leader: int
    replicas: List[int]
    isr: List[int]
    epoch: int = 0


@dataclass
class ElectionResult:
    topic: str
    partition_id: int
    old_leader: int
    new_leader: int
    epoch: int
    success: bool
    reason: str = ""


class BrokerController:
    def __init__(
        self,
        broker_id: int,
        topic_manager: TopicManager,
        replication_manager: Optional[ReplicationManager] = None,
        session_timeout_ms: int = BROKER_SESSION_TIMEOUT_MS,
    ):
        self._broker_id = broker_id
        self._topic_manager = topic_manager
        self._replication_manager = replication_manager
        self._session_timeout_ms = session_timeout_ms
        self._is_controller = False
        self._controller_epoch: int = 0
        self._brokers: Dict[int, BrokerInfo] = {}
        self._assignments: Dict[Tuple[str, int], PartitionAssignment] = {}
        self._election_history: List[ElectionResult] = []
        self._running = False
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._rebalance_task: Optional[asyncio.Task] = None
        self._failover_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()
        self._pending_reassignments: List[Tuple[str, int, List[int]]] = []
        self._controller_change_listeners: List[Any] = []

    @property
    def broker_id(self) -> int:
        return self._broker_id

    @property
    def is_controller(self) -> bool:
        return self._is_controller

    @property
    def controller_epoch(self) -> int:
        return self._controller_epoch

    @property
    def active_broker_count(self) -> int:
        return sum(1 for b in self._brokers.values() if b.is_alive)

    @property
    def stats(self) -> Dict[str, Any]:
        return {
            "broker_id": self._broker_id,
            "is_controller": self._is_controller,
            "controller_epoch": self._controller_epoch,
            "total_brokers": len(self._brokers),
            "active_brokers": self.active_broker_count,
            "total_assignments": len(self._assignments),
            "elections_performed": len(self._election_history),
            "pending_reassignments": len(self._pending_reassignments),
        }

    def register_broker(self, broker_id: int, host: str, port: int, rack: str = "") -> BrokerInfo:
        info = BrokerInfo(
            broker_id=broker_id,
            host=host,
            port=port,
            state=BrokerState.ONLINE,
            rack=rack,
        )
        self._brokers[broker_id] = info
        self._topic_manager.update_available_brokers(
            [b.broker_id for b in self._brokers.values() if b.is_alive]
        )
        logger.info("Registered broker %d at %s:%d", broker_id, host, port)
        return info

    def unregister_broker(self, broker_id: int) -> None:
        info = self._brokers.get(broker_id)
        if info:
            info.state = BrokerState.OFFLINE
            logger.info("Unregistered broker %d", broker_id)
            self._topic_manager.update_available_brokers(
                [b.broker_id for b in self._brokers.values() if b.is_alive]
            )

    def update_heartbeat(self, broker_id: int) -> None:
        info = self._brokers.get(broker_id)
        if info:
            info.last_heartbeat = time.time()
            if info.state == BrokerState.STARTING:
                info.state = BrokerState.ONLINE

    def get_broker(self, broker_id: int) -> Optional[BrokerInfo]:
        return self._brokers.get(broker_id)

    def get_all_brokers(self) -> Dict[int, BrokerInfo]:
        return dict(self._brokers)

    def get_live_brokers(self) -> List[BrokerInfo]:
        return [b for b in self._brokers.values() if b.is_alive]

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self.register_broker(
            self._broker_id,
            "localhost",
            9090,
        )
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        self._rebalance_task = asyncio.create_task(self._rebalance_loop())
        logger.info("Controller started on broker %d", self._broker_id)

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        for task in (self._heartbeat_task, self._rebalance_task, self._failover_task):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        logger.info("Controller stopped on broker %d", self._broker_id)

    async def become_controller(self, epoch: int) -> None:
        async with self._lock:
            if epoch <= self._controller_epoch:
                logger.warning(
                    "Ignoring stale controller epoch %d (current=%d)",
                    epoch, self._controller_epoch,
                )
                return
            self._is_controller = True
            self._controller_epoch = epoch
            await self._rebuild_assignments()
            for listener in self._controller_change_listeners:
                try:
                    if asyncio.iscoroutinefunction(listener):
                        await listener(self._broker_id, epoch)
                    else:
                        listener(self._broker_id, epoch)
                except Exception as exc:
                    logger.error("Controller change listener error: %s", exc)
            logger.info("Broker %d became controller (epoch %d)", self._broker_id, epoch)

    async def resign_controller(self) -> None:
        async with self._lock:
            self._is_controller = False
            logger.info("Broker %d resigned as controller", self._broker_id)

    def add_controller_change_listener(self, listener: Any) -> None:
        self._controller_change_listeners.append(listener)

    async def _rebuild_assignments(self) -> None:
        self._assignments.clear()
        for topic_name in self._topic_manager.list_topics():
            partitions = self._topic_manager.get_all_partitions(topic_name)
            for pid, partition in partitions.items():
                replicas = partition.get_all_replicas()
                leader_id = -1
                replica_list = []
                isr_list = []
                for bid, replica in replicas.items():
                    replica_list.append(bid)
                    if replica.role == PartitionRole.LEADER:
                        leader_id = bid
                    if replica.is_in_sync:
                        isr_list.append(bid)
                self._assignments[(topic_name, pid)] = PartitionAssignment(
                    topic=topic_name,
                    partition_id=pid,
                    leader=leader_id,
                    replicas=replica_list,
                    isr=isr_list,
                    epoch=partition.leader_epoch,
                )

    async def elect_leader(
        self, topic: str, partition_id: int, preferred_leader: Optional[int] = None
    ) -> ElectionResult:
        async with self._lock:
            partition = self._topic_manager.get_partition(topic, partition_id)
            if partition is None:
                return ElectionResult(
                    topic=topic,
                    partition_id=partition_id,
                    old_leader=-1,
                    new_leader=-1,
                    epoch=0,
                    success=False,
                    reason="Partition not found",
                )
            replicas = partition.get_all_replicas()
            old_leader = -1
            for bid, r in replicas.items():
                if r.role == PartitionRole.LEADER:
                    old_leader = bid
                    break

            candidates = []
            if preferred_leader is not None and preferred_leader in replicas:
                rep = replicas[preferred_leader]
                broker = self._brokers.get(preferred_leader)
                if broker and broker.is_alive and rep.is_in_sync:
                    candidates.append(preferred_leader)

            if not candidates:
                isr_candidates = [
                    bid for bid, r in replicas.items()
                    if r.is_in_sync and self._is_broker_alive(bid)
                ]
                isr_candidates.sort(key=lambda bid: replicas[bid].last_offset, reverse=True)
                candidates = isr_candidates

            if not candidates:
                all_alive = [
                    bid for bid in replicas
                    if self._is_broker_alive(bid)
                ]
                all_alive.sort(key=lambda bid: replicas[bid].last_offset, reverse=True)
                candidates = all_alive

            if not candidates:
                result = ElectionResult(
                    topic=topic,
                    partition_id=partition_id,
                    old_leader=old_leader,
                    new_leader=-1,
                    epoch=partition.leader_epoch,
                    success=False,
                    reason="No eligible replicas available",
                )
                self._election_history.append(result)
                return result

            new_leader = candidates[0]
            new_epoch = partition.leader_epoch + 1

            if new_leader == partition.broker_id:
                partition.become_leader(new_epoch)
            else:
                partition.become_follower(new_epoch, new_leader)

            key = (topic, partition_id)
            if key in self._assignments:
                self._assignments[key].leader = new_leader
                self._assignments[key].epoch = new_epoch

            if self._replication_manager:
                self._replication_manager.on_leader_change(topic, partition_id, new_leader)

            result = ElectionResult(
                topic=topic,
                partition_id=partition_id,
                old_leader=old_leader,
                new_leader=new_leader,
                epoch=new_epoch,
                success=True,
            )
            self._election_history.append(result)
            logger.info(
                "Elected leader for %s-%d: %d -> %d (epoch %d)",
                topic, partition_id, old_leader, new_leader, new_epoch,
            )
            return result

    async def elect_preferred_leaders(self) -> List[ElectionResult]:
        results = []
        for key, assignment in list(self._assignments.items()):
            if not assignment.replicas:
                continue
            preferred = assignment.replicas[0]
            if preferred == assignment.leader:
                continue
            if not self._is_broker_alive(preferred):
                continue
            result = await self.elect_leader(
                assignment.topic, assignment.partition_id, preferred_leader=preferred
            )
            results.append(result)
        return results

    async def handle_broker_failure(self, failed_broker_id: int) -> List[ElectionResult]:
        info = self._brokers.get(failed_broker_id)
        if info:
            info.state = BrokerState.OFFLINE
        results = []
        affected = [
            (key, assignment) for key, assignment in self._assignments.items()
            if assignment.leader == failed_broker_id
        ]
        for key, assignment in affected:
            partition = self._topic_manager.get_partition(assignment.topic, assignment.partition_id)
            if partition:
                partition.mark_replica_alive(failed_broker_id, False)
            result = await self.elect_leader(assignment.topic, assignment.partition_id)
            results.append(result)
        self._topic_manager.update_available_brokers(
            [b.broker_id for b in self._brokers.values() if b.is_alive]
        )
        logger.info(
            "Handled failure of broker %d: %d elections performed",
            failed_broker_id, len(results),
        )
        return results

    async def handle_broker_recovery(self, broker_id: int) -> None:
        info = self._brokers.get(broker_id)
        if info:
            info.state = BrokerState.ONLINE
            info.last_heartbeat = time.time()
        self._topic_manager.update_available_brokers(
            [b.broker_id for b in self._brokers.values() if b.is_alive]
        )
        for key, assignment in self._assignments.items():
            if broker_id in assignment.replicas:
                partition = self._topic_manager.get_partition(
                    assignment.topic, assignment.partition_id
                )
                if partition:
                    partition.mark_replica_alive(broker_id, True)
                    if self._replication_manager:
                        await self._replication_manager.trigger_catchup(
                            assignment.topic, assignment.partition_id
                        )
        logger.info("Handled recovery of broker %d", broker_id)

    async def reassign_partitions(
        self, reassignments: List[Tuple[str, int, List[int]]]
    ) -> List[bool]:
        results = []
        for topic, partition_id, new_replicas in reassignments:
            try:
                self._topic_manager.reassign_partition(topic, partition_id, new_replicas)
                key = (topic, partition_id)
                if key in self._assignments:
                    self._assignments[key].replicas = new_replicas
                results.append(True)
                logger.info(
                    "Reassigned %s-%d to replicas %s",
                    topic, partition_id, new_replicas,
                )
            except Exception as exc:
                logger.error("Reassignment failed for %s-%d: %s", topic, partition_id, exc)
                results.append(False)
        return results

    async def orchestrate_topic_creation(
        self,
        topic: str,
        partition_count: int,
        replication_factor: int,
        config: Optional[Dict[str, Any]] = None,
    ) -> TopicMetadata:
        if not self._is_controller:
            raise ValueError("Not the controller")
        live_brokers = self.get_live_brokers()
        if replication_factor > len(live_brokers):
            raise ValueError(
                f"Replication factor {replication_factor} exceeds live brokers ({len(live_brokers)})"
            )
        metadata = self._topic_manager.create_topic(
            topic, partition_count, replication_factor, config
        )
        partitions = self._topic_manager.get_all_partitions(topic)
        for pid, partition in partitions.items():
            replicas = partition.get_all_replicas()
            leader_id = -1
            replica_list = []
            isr_list = []
            for bid, r in replicas.items():
                replica_list.append(bid)
                if r.role == PartitionRole.LEADER:
                    leader_id = bid
                if r.is_in_sync:
                    isr_list.append(bid)
            self._assignments[(topic, pid)] = PartitionAssignment(
                topic=topic,
                partition_id=pid,
                leader=leader_id,
                replicas=replica_list,
                isr=isr_list,
                epoch=partition.leader_epoch,
            )
            if self._replication_manager:
                self._replication_manager.register_partition(topic, pid, partition)
        logger.info(
            "Orchestrated creation of topic '%s' (%d partitions, rf=%d)",
            topic, partition_count, replication_factor,
        )
        return metadata

    async def orchestrate_topic_deletion(self, topic: str) -> None:
        if not self._is_controller:
            raise ValueError("Not the controller")
        partitions = self._topic_manager.get_all_partitions(topic)
        for pid in partitions:
            key = (topic, pid)
            self._assignments.pop(key, None)
            if self._replication_manager:
                self._replication_manager.unregister_partition(topic, pid)
        self._topic_manager.delete_topic(topic)
        logger.info("Orchestrated deletion of topic '%s'", topic)

    def _is_broker_alive(self, broker_id: int) -> bool:
        info = self._brokers.get(broker_id)
        if info is None:
            return broker_id == self._broker_id
        return info.is_alive

    async def _heartbeat_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(CONTROLLER_HEARTBEAT_INTERVAL)
            except asyncio.CancelledError:
                return
            now = time.time()
            for bid, info in list(self._brokers.items()):
                if bid == self._broker_id:
                    info.last_heartbeat = now
                    continue
                if info.idle_time_ms > self._session_timeout_ms and info.is_alive:
                    logger.warning(
                        "Broker %d heartbeat timeout (idle %.0fms)",
                        bid, info.idle_time_ms,
                    )
                    if self._is_controller:
                        await self.handle_broker_failure(bid)

    async def _rebalance_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(PARTITION_REBALANCE_INTERVAL)
            except asyncio.CancelledError:
                return
            if not self._is_controller:
                continue
            if self._pending_reassignments:
                batch = self._pending_reassignments[:10]
                self._pending_reassignments = self._pending_reassignments[10:]
                await self.reassign_partitions(batch)
            await self._check_balance()

    async def _check_balance(self) -> None:
        broker_loads: Dict[int, int] = {}
        for info in self._brokers.values():
            if info.is_alive:
                broker_loads[info.broker_id] = 0
        for assignment in self._assignments.values():
            if assignment.leader in broker_loads:
                broker_loads[assignment.leader] += 1
        if not broker_loads:
            return
        loads = list(broker_loads.values())
        if not loads:
            return
        max_load = max(loads)
        min_load = min(loads)
        if max_load - min_load <= 1:
            return
        overloaded = [bid for bid, load in broker_loads.items() if load == max_load]
        underloaded = [bid for bid, load in broker_loads.items() if load == min_load]
        for over_bid in overloaded:
            if not underloaded:
                break
            movable = [
                assignment for assignment in self._assignments.values()
                if assignment.leader == over_bid
            ]
            if movable:
                target = underloaded.pop(0)
                assignment = movable[0]
                if target in assignment.replicas:
                    self._pending_reassignments.append(
                        (assignment.topic, assignment.partition_id, assignment.replicas)
                    )

    def get_assignment(self, topic: str, partition_id: int) -> Optional[PartitionAssignment]:
        return self._assignments.get((topic, partition_id))

    def get_all_assignments(self) -> Dict[Tuple[str, int], PartitionAssignment]:
        return dict(self._assignments)

    def get_election_history(self) -> List[ElectionResult]:
        return list(self._election_history)

    def schedule_reassignment(self, topic: str, partition_id: int, new_replicas: List[int]) -> None:
        self._pending_reassignments.append((topic, partition_id, new_replicas))

    async def controller_failover(self) -> Optional[int]:
        if self._is_controller:
            return self._broker_id
        candidates = sorted(
            [b for b in self._brokers.values() if b.is_alive],
            key=lambda b: b.broker_id,
        )
        if not candidates:
            return None
        new_controller = candidates[0]
        if new_controller.broker_id == self._broker_id:
            new_epoch = self._controller_epoch + 1
            await self.become_controller(new_epoch)
            return self._broker_id
        return new_controller.broker_id
