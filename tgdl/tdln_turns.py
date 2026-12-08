"""Fair small turns within one runtime's scheduled tdln authorization."""
from __future__ import annotations

import time

from tgdl.tdln_backend import scheduled_session
from tgdl.tdln_batch import BATCH_SIZE, BATCH_WINDOW


class TdlnChannelTurns:
    def __init__(self):
        self._turn = 0
        self._served = {}  # peer -> most recent successfully admitted turn
        self._issued = 0
        self._previous = None
        self._pledged = set()
        self._initial_peers = set()
        self._fill_until = 0.0

    def started(self, peer):
        # Only successful claims advance the rotation, not scans/failed admissions.
        if not self._issued:
            self._turn += 1
            self._served[peer] = self._turn
            self._previous = peer
            self._pledged.clear()
            self._fill_until = time.monotonic() + BATCH_WINDOW
        self._issued += 1

    def resumed(self, key, slots, group):
        # Recovery/resize paths can reacquire a parked permit outside candidates().
        active = slots.tdln_group_keys(group)
        if key not in active:
            return
        if active == {key}:
            self._issued = 0
        self.started(key[0])
        self._fill_until = 0.0  # resuming is not an initial fresh-file cohort

    def candidates(self, channels, slots, group, session, history, paused, *, can_fill=True):
        """See all *otherwise eligible* channel heads before applying the session fence.

        channels holds (subscription, ordered eligible jobs) per channel. A suspended
        file keeps its original route, and native work never waits for a tdln turn.
        """
        if session is None:
            return [(item, job) for item, jobs in channels
                    for job in (jobs if jobs and (jobs[0].peer_id, jobs[0].message_id) in paused else jobs[:1])]

        routes = {}

        def route(item, job):
            key = job.peer_id, job.message_id
            if key in paused:
                return slots.suspended_tdln_session(key)
            route_key = key, "comment_parent" in item
            if route_key not in routes:
                routes[route_key] = scheduled_session(session, history, key, item=item)
            return routes[route_key]

        ranks = {}
        parked = set()
        for item, jobs in channels:
            if not jobs or route(item, jobs[0]) is None:
                continue
            peer = jobs[0].peer_id
            rank = int(item.get("priority", 0))
            ranks[peer] = max(rank, ranks.get(peer, rank))
            if (peer, jobs[0].message_id) in paused:
                parked.add(peer)

        active = slots.tdln_group_keys(group)
        if not active:
            self._issued = 0
            self._initial_peers = set(ranks)
            # The last two members may finish on the same poll, so there need
            # not have been a free slot to observe a rival while still running.
            eligible = set(ranks)
            owner = self._previous
            # Same-rank parked files were already started; resuming them is
            # not a fresh refill and keeps the scheduler's resume-first rule.
            if owner in ranks and owner not in parked:
                waiting = {p for p in ranks if p != owner and ranks[p] >= ranks[owner]}
                if waiting:
                    # With equal high backlogs, discarding every lower peer at
                    # each natural drain would disable secondary weighted turns.
                    eligible.discard(owner)
                    if waiting & self._pledged:
                        # We actually withheld a possible refill for a rival.
                        # Honor that handoff if a qualifying waiter still exists.
                        best_rank = max(ranks[p] for p in waiting)
                        eligible = {p for p in waiting if ranks[p] == best_rank}

            # At a natural boundary preserve each worker's original *cross-rank*
            # policy: strict in the GUI, weighted occupancy on secondary accounts.
            # Only break ties within a rank (parked first, then least recent).
            best = {}
            order = {p: (p not in parked, self._served.get(p, 0)) for p in eligible}
            for p, score in order.items():
                rank = ranks[p]
                best[rank] = min(best.get(rank, score), score)
            allowed = {p for p in eligible if order[p] == best[ranks[p]]}
        else:
            peer = next(iter(active))[0]  # one coordinator cannot mix channels
            allowed = {peer}
            if peer in ranks:
                rivals = [p for p in ranks if p != peer and ranks[p] >= ranks[peer]]
                # Let an initial same-rank cohort fill together, not trickle in
                # replacements after members finish. A newly waiting peer closes
                # the cohort immediately. Never pause files to perform a handoff.
                if rivals and not (
                    all(p in self._initial_peers and ranks[p] == ranks[peer] for p in rivals)
                    and self._issued == len(active) < BATCH_SIZE
                    and time.monotonic() < self._fill_until
                ):
                    allowed.clear()
                    if (can_fill and peer not in parked and self._previous == peer
                            and slots.tdln_available(session, group=group, peer=peer)):
                        self._pledged.update(rivals)

        result = []
        for item, jobs in channels:
            for job in jobs:
                key = job.peer_id, job.message_id
                backend = route(item, job)
                if backend is not None and (
                    (job.peer_id not in allowed and not (key in paused and active))
                    or not slots.tdln_available(backend, group=group, peer=job.peer_id)
                ):
                    continue
                result.append((item, job))
                if key not in paused:
                    break
        return result
