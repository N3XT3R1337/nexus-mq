from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Optional, List, Dict, Callable, Awaitable, Set


class NodeStatus(Enum):
    ALIVE = auto()
    SUSPECTED = auto()
    DEAD = auto()
    LEAVING = auto()
    JOINING = auto()


@dataclass
class NodeInfo:
    node_id: str
    host: str
    port: int
    status: NodeStatus = NodeStatus.ALIVE
    metadata: Dict[str, Any] = field(default_factory=dict)
    joined_at: float = 0.0
    last_seen: float = 0.0
    generation: int = 0
    rack: Optional[str] = None
    is_voter: bool = True


@dataclass
class MembershipChange:
    change_type: str
    node_id: str
    node_info: Optional[NodeInfo] = None
    timestamp: float = 0.0


class ClusterMembership:
    def __init__(
        self,
        local_node_id: str,
        local_host: str = "127.0.0.1",
        local_port: int = 9000,
        suspect_timeout_s: float = 5.0,
        dead_timeout_s: float = 30.0,
        on_membership_change: Optional[Callable[[MembershipChange], Awaitable[None]]] = None,
    ):
        self._local_node_id = local_node_id
        self._suspect_timeout = suspect_timeout_s
        self._dead_timeout = dead_timeout_s
        self._on_membership_change = on_membership_change
        self._nodes: Dict[str, NodeInfo] = {}
        self._change_log: List[MembershipChange] = []
        self._version = 0
        self._monitor_task: Optional[asyncio.Task] = None
        self._running = False
        self._lock = asyncio.Lock()

        now = time.time()
        local_info = NodeInfo(
            node_id=local_node_id,
            host=local_host,
            port=local_port,
            status=NodeStatus.ALIVE,
            joined_at=now,
            last_seen=now,
        )
        self._nodes[local_node_id] = local_info

    @property
    def local_node_id(self) -> str:
        return self._local_node_id

    @property
    def version(self) -> int:
        return self._version

    @property
    def node_count(self) -> int:
        return len(self._nodes)

    @property
    def alive_count(self) -> int:
        return sum(1 for n in self._nodes.values() if n.status == NodeStatus.ALIVE)

    @property
    def voter_count(self) -> int:
        return sum(1 for n in self._nodes.values() if n.is_voter and n.status in (NodeStatus.ALIVE, NodeStatus.SUSPECTED))

    async def start(self) -> None:
        self._running = True
        loop = asyncio.get_event_loop()
        self._monitor_task = loop.create_task(self._monitor_loop())

    async def stop(self) -> None:
        self._running = False
        if self._monitor_task and not self._monitor_task.done():
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass

    async def _monitor_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(1.0)
                await self._check_node_health()
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    async def _check_node_health(self) -> None:
        now = time.time()
        async with self._lock:
            for node_id, node in list(self._nodes.items()):
                if node_id == self._local_node_id:
                    node.last_seen = now
                    continue
                if node.status == NodeStatus.LEAVING or node.status == NodeStatus.JOINING:
                    continue

                time_since_seen = now - node.last_seen

                if node.status == NodeStatus.ALIVE and time_since_seen > self._suspect_timeout:
                    node.status = NodeStatus.SUSPECTED
                    self._version += 1
                    change = MembershipChange(
                        change_type="suspected",
                        node_id=node_id,
                        node_info=node,
                        timestamp=now,
                    )
                    self._change_log.append(change)
                    if self._on_membership_change:
                        await self._on_membership_change(change)

                elif node.status == NodeStatus.SUSPECTED and time_since_seen > self._dead_timeout:
                    node.status = NodeStatus.DEAD
                    self._version += 1
                    change = MembershipChange(
                        change_type="dead",
                        node_id=node_id,
                        node_info=node,
                        timestamp=now,
                    )
                    self._change_log.append(change)
                    if self._on_membership_change:
                        await self._on_membership_change(change)

    async def join(
        self,
        node_id: str,
        host: str,
        port: int,
        metadata: Optional[Dict[str, Any]] = None,
        rack: Optional[str] = None,
        is_voter: bool = True,
    ) -> NodeInfo:
        async with self._lock:
            now = time.time()
            if node_id in self._nodes:
                existing = self._nodes[node_id]
                existing.host = host
                existing.port = port
                existing.status = NodeStatus.ALIVE
                existing.last_seen = now
                existing.generation += 1
                if metadata:
                    existing.metadata.update(metadata)
                existing.rack = rack
                existing.is_voter = is_voter
                node_info = existing
            else:
                node_info = NodeInfo(
                    node_id=node_id,
                    host=host,
                    port=port,
                    metadata=metadata or {},
                    joined_at=now,
                    last_seen=now,
                    rack=rack,
                    is_voter=is_voter,
                )
                self._nodes[node_id] = node_info

            self._version += 1
            change = MembershipChange(
                change_type="join",
                node_id=node_id,
                node_info=node_info,
                timestamp=now,
            )
            self._change_log.append(change)
            if self._on_membership_change:
                await self._on_membership_change(change)
            return node_info

    async def leave(self, node_id: str) -> bool:
        async with self._lock:
            if node_id not in self._nodes:
                return False
            node = self._nodes[node_id]
            node.status = NodeStatus.LEAVING
            self._version += 1
            now = time.time()
            change = MembershipChange(
                change_type="leave",
                node_id=node_id,
                node_info=node,
                timestamp=now,
            )
            self._change_log.append(change)
            if self._on_membership_change:
                await self._on_membership_change(change)
            return True

    async def remove(self, node_id: str) -> bool:
        async with self._lock:
            if node_id not in self._nodes or node_id == self._local_node_id:
                return False
            node = self._nodes.pop(node_id)
            self._version += 1
            now = time.time()
            change = MembershipChange(
                change_type="remove",
                node_id=node_id,
                node_info=node,
                timestamp=now,
            )
            self._change_log.append(change)
            if self._on_membership_change:
                await self._on_membership_change(change)
            return True

    async def heartbeat(self, node_id: str) -> bool:
        async with self._lock:
            if node_id not in self._nodes:
                return False
            node = self._nodes[node_id]
            node.last_seen = time.time()
            if node.status == NodeStatus.SUSPECTED:
                node.status = NodeStatus.ALIVE
                self._version += 1
            return True

    def get_node(self, node_id: str) -> Optional[NodeInfo]:
        return self._nodes.get(node_id)

    def get_all_nodes(self) -> Dict[str, NodeInfo]:
        return dict(self._nodes)

    def get_alive_nodes(self) -> List[NodeInfo]:
        return [n for n in self._nodes.values() if n.status == NodeStatus.ALIVE]

    def get_peers(self) -> List[NodeInfo]:
        return [
            n for n in self._nodes.values()
            if n.node_id != self._local_node_id and n.status in (NodeStatus.ALIVE, NodeStatus.SUSPECTED)
        ]

    def get_peer_ids(self) -> List[str]:
        return [n.node_id for n in self.get_peers()]

    def get_voters(self) -> List[NodeInfo]:
        return [
            n for n in self._nodes.values()
            if n.is_voter and n.status in (NodeStatus.ALIVE, NodeStatus.SUSPECTED)
        ]

    def is_node_alive(self, node_id: str) -> bool:
        node = self._nodes.get(node_id)
        return node is not None and node.status == NodeStatus.ALIVE

    def get_changes_since(self, version: int) -> List[MembershipChange]:
        if version >= len(self._change_log):
            return []
        return list(self._change_log[version:])

    def get_nodes_by_rack(self) -> Dict[Optional[str], List[NodeInfo]]:
        racks: Dict[Optional[str], List[NodeInfo]] = {}
        for node in self._nodes.values():
            rack = node.rack
            if rack not in racks:
                racks[rack] = []
            racks[rack].append(node)
        return racks

    def get_nodes_by_status(self, status: NodeStatus) -> List[NodeInfo]:
        return [n for n in self._nodes.values() if n.status == status]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "local_node_id": self._local_node_id,
            "version": self._version,
            "nodes": {
                nid: {
                    "node_id": n.node_id,
                    "host": n.host,
                    "port": n.port,
                    "status": n.status.name,
                    "joined_at": n.joined_at,
                    "last_seen": n.last_seen,
                    "generation": n.generation,
                    "rack": n.rack,
                    "is_voter": n.is_voter,
                    "metadata": n.metadata,
                }
                for nid, n in self._nodes.items()
            },
        }
