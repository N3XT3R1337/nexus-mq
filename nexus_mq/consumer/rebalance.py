import asyncio
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Protocol, Callable, Awaitable
from collections import defaultdict


TopicPartition = tuple[str, int]


class AssignmentStrategy(Enum):
    RANGE = "range"
    ROUND_ROBIN = "round_robin"
    COOPERATIVE_STICKY = "cooperative_sticky"


class RebalanceListener(Protocol):
    async def on_partitions_revoked(self, partitions: list[TopicPartition]) -> None: ...
    async def on_partitions_assigned(self, partitions: list[TopicPartition]) -> None: ...


@dataclass
class MemberSubscription:
    member_id: str
    topics: list[str]
    user_data: bytes = b""


@dataclass
class Assignment:
    member_id: str
    partitions: list[TopicPartition] = field(default_factory=list)


class RangeAssignor:
    name: str = "range"

    def assign(
        self,
        members: list[MemberSubscription],
        topic_partitions: dict[str, list[int]],
    ) -> list[Assignment]:
        assignments: dict[str, list[TopicPartition]] = defaultdict(list)

        for topic, partitions in sorted(topic_partitions.items()):
            interested = sorted(
                [m for m in members if topic in m.topics],
                key=lambda m: m.member_id,
            )
            if not interested:
                continue

            sorted_partitions = sorted(partitions)
            num_partitions = len(sorted_partitions)
            num_members = len(interested)
            partitions_per_member = num_partitions // num_members
            remainder = num_partitions % num_members

            idx = 0
            for i, member in enumerate(interested):
                count = partitions_per_member + (1 if i < remainder else 0)
                for p in sorted_partitions[idx:idx + count]:
                    assignments[member.member_id].append((topic, p))
                idx += count

        return [
            Assignment(member_id=m.member_id, partitions=assignments.get(m.member_id, []))
            for m in members
        ]


class RoundRobinAssignor:
    name: str = "round_robin"

    def assign(
        self,
        members: list[MemberSubscription],
        topic_partitions: dict[str, list[int]],
    ) -> list[Assignment]:
        assignments: dict[str, list[TopicPartition]] = defaultdict(list)

        all_tps: list[TopicPartition] = []
        for topic in sorted(topic_partitions.keys()):
            for pid in sorted(topic_partitions[topic]):
                all_tps.append((topic, pid))

        sorted_members = sorted(members, key=lambda m: m.member_id)
        if not sorted_members:
            return []

        member_idx = 0
        for tp in all_tps:
            topic = tp[0]
            start = member_idx
            while True:
                member = sorted_members[member_idx % len(sorted_members)]
                member_idx += 1
                if topic in member.topics:
                    assignments[member.member_id].append(tp)
                    break
                if member_idx - start >= len(sorted_members):
                    break

        return [
            Assignment(member_id=m.member_id, partitions=assignments.get(m.member_id, []))
            for m in sorted_members
        ]


class StickyAssignor:
    name: str = "cooperative_sticky"

    def __init__(self) -> None:
        self._previous_assignment: dict[str, list[TopicPartition]] = {}

    def assign(
        self,
        members: list[MemberSubscription],
        topic_partitions: dict[str, list[int]],
    ) -> list[Assignment]:
        all_tps: set[TopicPartition] = set()
        for topic, partitions in topic_partitions.items():
            for pid in partitions:
                all_tps.add((topic, pid))

        current_members = {m.member_id for m in members}
        member_topics: dict[str, set[str]] = {
            m.member_id: set(m.topics) for m in members
        }

        assignments: dict[str, list[TopicPartition]] = defaultdict(list)
        assigned: set[TopicPartition] = set()

        for member_id, prev_parts in self._previous_assignment.items():
            if member_id not in current_members:
                continue
            topics = member_topics.get(member_id, set())
            for tp in prev_parts:
                if tp in all_tps and tp[0] in topics and tp not in assigned:
                    assignments[member_id].append(tp)
                    assigned.add(tp)

        unassigned = sorted(all_tps - assigned)
        sorted_members = sorted(members, key=lambda m: len(assignments.get(m.member_id, [])))

        for tp in unassigned:
            best_member: Optional[str] = None
            best_count = float("inf")
            for member in sorted_members:
                if tp[0] in member_topics.get(member.member_id, set()):
                    count = len(assignments.get(member.member_id, []))
                    if count < best_count:
                        best_count = count
                        best_member = member.member_id

            if best_member is not None:
                assignments[best_member].append(tp)

        self._balance(assignments, member_topics)

        self._previous_assignment = dict(assignments)

        return [
            Assignment(member_id=m.member_id, partitions=assignments.get(m.member_id, []))
            for m in members
        ]

    def _balance(
        self,
        assignments: dict[str, list[TopicPartition]],
        member_topics: dict[str, set[str]],
    ) -> None:
        max_iterations = 100
        for _ in range(max_iterations):
            counts = {mid: len(parts) for mid, parts in assignments.items()}
            if not counts:
                break

            max_member = max(counts, key=counts.get)
            min_member = min(counts, key=counts.get)

            if counts[max_member] - counts[min_member] <= 1:
                break

            moved = False
            for tp in list(assignments[max_member]):
                if tp[0] in member_topics.get(min_member, set()):
                    assignments[max_member].remove(tp)
                    assignments[min_member].append(tp)
                    moved = True
                    break

            if not moved:
                break

    def reset(self) -> None:
        self._previous_assignment.clear()


class CooperativeRebalancer:
    def __init__(
        self,
        strategy: AssignmentStrategy = AssignmentStrategy.COOPERATIVE_STICKY,
    ):
        self._strategy = strategy
        self._assignor = self._create_assignor(strategy)
        self._current_assignment: dict[str, list[TopicPartition]] = {}
        self._listeners: list[RebalanceListener] = []
        self._lock = asyncio.Lock()

    def _create_assignor(
        self, strategy: AssignmentStrategy
    ) -> RangeAssignor | RoundRobinAssignor | StickyAssignor:
        if strategy == AssignmentStrategy.RANGE:
            return RangeAssignor()
        elif strategy == AssignmentStrategy.ROUND_ROBIN:
            return RoundRobinAssignor()
        else:
            return StickyAssignor()

    def add_listener(self, listener: RebalanceListener) -> None:
        self._listeners.append(listener)

    def remove_listener(self, listener: RebalanceListener) -> None:
        self._listeners = [l for l in self._listeners if l is not listener]

    async def perform_rebalance(
        self,
        members: list[MemberSubscription],
        topic_partitions: dict[str, list[int]],
        my_member_id: str,
    ) -> list[TopicPartition]:
        async with self._lock:
            new_assignments = self._assignor.assign(members, topic_partitions)

            old_partitions = set(self._current_assignment.get(my_member_id, []))

            new_by_member: dict[str, list[TopicPartition]] = {}
            my_new_partitions: list[TopicPartition] = []
            for assignment in new_assignments:
                new_by_member[assignment.member_id] = assignment.partitions
                if assignment.member_id == my_member_id:
                    my_new_partitions = assignment.partitions

            new_set = set(my_new_partitions)

            revoked = sorted(old_partitions - new_set)
            if revoked:
                await self._notify_revoked(revoked)

            assigned = sorted(new_set - old_partitions)
            if assigned:
                await self._notify_assigned(assigned)

            self._current_assignment = new_by_member
            return my_new_partitions

    async def perform_incremental_rebalance(
        self,
        members: list[MemberSubscription],
        topic_partitions: dict[str, list[int]],
        my_member_id: str,
    ) -> list[TopicPartition]:
        async with self._lock:
            new_assignments = self._assignor.assign(members, topic_partitions)

            old_partitions = set(self._current_assignment.get(my_member_id, []))
            my_new_partitions: list[TopicPartition] = []
            new_by_member: dict[str, list[TopicPartition]] = {}

            for assignment in new_assignments:
                new_by_member[assignment.member_id] = assignment.partitions
                if assignment.member_id == my_member_id:
                    my_new_partitions = assignment.partitions

            new_set = set(my_new_partitions)
            revoked = sorted(old_partitions - new_set)

            if revoked:
                await self._notify_revoked(revoked)
                intermediate = old_partitions - set(revoked)
                added = sorted(new_set - intermediate)
                if added:
                    await self._notify_assigned(added)
            else:
                added = sorted(new_set - old_partitions)
                if added:
                    await self._notify_assigned(added)

            self._current_assignment = new_by_member
            return my_new_partitions

    async def _notify_revoked(self, partitions: list[TopicPartition]) -> None:
        for listener in self._listeners:
            try:
                await listener.on_partitions_revoked(partitions)
            except Exception:
                pass

    async def _notify_assigned(self, partitions: list[TopicPartition]) -> None:
        for listener in self._listeners:
            try:
                await listener.on_partitions_assigned(partitions)
            except Exception:
                pass

    def get_assignment(self, member_id: str) -> list[TopicPartition]:
        return list(self._current_assignment.get(member_id, []))

    def get_all_assignments(self) -> dict[str, list[TopicPartition]]:
        return {k: list(v) for k, v in self._current_assignment.items()}

    def reset(self) -> None:
        self._current_assignment.clear()
        if isinstance(self._assignor, StickyAssignor):
            self._assignor.reset()
