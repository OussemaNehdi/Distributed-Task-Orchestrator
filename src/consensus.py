"""Élection de leader — variante du Bully où le plus PETIT id alive gagne.

Étapes :
  - Le leader envoie un Heartbeat toutes les HEARTBEAT_INTERVAL secondes.
  - Chaque follower vérifie qu'il a reçu un Heartbeat récent ;
    sinon il déclenche une élection.
  - Election : un nœud envoie Election() à tous les nœuds d'id < self.id.
      * Si l'un répond OK -> on l'attend (lui-même va s'élire).
      * Si personne ne répond -> self devient leader et broadcast Coordinator().
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

import grpc

from .pb import node_pb2, node_pb2_grpc

HEARTBEAT_INTERVAL = 1.0   # le leader émet
HEARTBEAT_TIMEOUT  = 3.0   # follower considère le leader mort
ELECTION_TIMEOUT   = 2.0


@dataclass
class Peer:
    id: int
    addr: str  # "host:port"


@dataclass
class ConsensusState:
    self_id: int
    peers: Dict[int, Peer]                      # id -> Peer (sans soi-même)
    leader_id: Optional[int] = None
    term: int = 0
    last_heartbeat: float = 0.0
    in_election: bool = False
    stop: threading.Event = field(default_factory=threading.Event)
    lock: threading.RLock = field(default_factory=threading.RLock)

    def is_leader(self) -> bool:
        return self.leader_id == self.self_id


def _stub(addr: str) -> node_pb2_grpc.NodeStub:
    ch = grpc.insecure_channel(addr)
    return node_pb2_grpc.NodeStub(ch)


class Consensus:
    """Boucle de consensus (heartbeat + détection + élection)."""

    def __init__(self, state: ConsensusState, log: Callable[[str], None]):
        self.s = state
        self.log = log

    # ---------- API publique ----------

    def start(self) -> None:
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._monitor_loop, daemon=True).start()
        # Au démarrage, on tente une élection : le plus petit id deviendra leader.
        threading.Thread(target=self.start_election, daemon=True).start()

    def stop(self) -> None:
        self.s.stop.set()

    # ---------- RPC handlers (appelés par node.py) ----------

    def on_heartbeat(self, req: node_pb2.HeartbeatMsg) -> node_pb2.HeartbeatAck:
        with self.s.lock:
            if req.term >= self.s.term:
                self.s.term = req.term
                self.s.leader_id = req.leader_id
                self.s.last_heartbeat = time.time()
                self.s.in_election = False
            return node_pb2.HeartbeatAck(ok=True, leader_id=self.s.leader_id or 0)

    def on_election(self, req: node_pb2.ElectionMsg) -> node_pb2.ElectionAck:
        # On reçoit Election d'un nœud d'id > self.id : on lui répond OK
        # et on lance notre propre élection (plus petit doit gagner).
        if req.from_id > self.s.self_id:
            threading.Thread(target=self.start_election, daemon=True).start()
            return node_pb2.ElectionAck(ok=True, from_id=self.s.self_id)
        # Cas dégénéré (id égal ou plus petit) : on accepte aussi.
        return node_pb2.ElectionAck(ok=True, from_id=self.s.self_id)

    def on_coordinator(self, req: node_pb2.CoordinatorMsg) -> node_pb2.CoordinatorAck:
        with self.s.lock:
            if req.term >= self.s.term:
                self.s.term = req.term
                self.s.leader_id = req.leader_id
                self.s.in_election = False
                self.s.last_heartbeat = time.time()
                self.log(f"[CONS] Nouveau leader = node{req.leader_id} (term {req.term})")
        return node_pb2.CoordinatorAck(ok=True)

    # ---------- Élection ----------

    def start_election(self) -> None:
        with self.s.lock:
            if self.s.in_election:
                return
            self.s.in_election = True

        self.log(f"[CONS] node{self.s.self_id} déclenche une élection")

        smaller = [p for pid, p in self.s.peers.items() if pid < self.s.self_id]
        someone_smaller_alive = False

        for p in smaller:
            try:
                stub = _stub(p.addr)
                ack = stub.Election(
                    node_pb2.ElectionMsg(from_id=self.s.self_id),
                    timeout=ELECTION_TIMEOUT,
                )
                if ack.ok:
                    someone_smaller_alive = True
                    self.log(f"[CONS] node{p.id} est vivant -> il prend le relais")
            except grpc.RpcError:
                # nœud injoignable
                pass

        if not someone_smaller_alive:
            self._become_leader()
        else:
            # On laisse les nœuds d'id plus petit s'élire ; on attend leur Coordinator.
            time.sleep(ELECTION_TIMEOUT)
            with self.s.lock:
                # Si personne ne s'est annoncé, on retente.
                if self.s.leader_id is None or (time.time() - self.s.last_heartbeat) > HEARTBEAT_TIMEOUT:
                    self.s.in_election = False
                    threading.Thread(target=self._become_leader, daemon=True).start()
                else:
                    self.s.in_election = False

    def _become_leader(self) -> None:
        with self.s.lock:
            self.s.term += 1
            self.s.leader_id = self.s.self_id
            self.s.in_election = False
            term = self.s.term
        self.log(f"[CONS] node{self.s.self_id} devient LEADER (term {term})")

        for p in self.s.peers.values():
            try:
                stub = _stub(p.addr)
                stub.Coordinator(
                    node_pb2.CoordinatorMsg(leader_id=self.s.self_id, term=term),
                    timeout=ELECTION_TIMEOUT,
                )
            except grpc.RpcError:
                pass

    # ---------- Boucles ----------

    def _heartbeat_loop(self) -> None:
        while not self.s.stop.is_set():
            time.sleep(HEARTBEAT_INTERVAL)
            with self.s.lock:
                is_leader = self.s.is_leader()
                term = self.s.term
            if not is_leader:
                continue
            for p in self.s.peers.values():
                try:
                    stub = _stub(p.addr)
                    stub.Heartbeat(
                        node_pb2.HeartbeatMsg(
                            from_id=self.s.self_id,
                            leader_id=self.s.self_id,
                            term=term,
                        ),
                        timeout=HEARTBEAT_INTERVAL,
                    )
                except grpc.RpcError:
                    pass

    def _monitor_loop(self) -> None:
        while not self.s.stop.is_set():
            time.sleep(HEARTBEAT_INTERVAL / 2)
            with self.s.lock:
                if self.s.is_leader():
                    continue
                if self.s.leader_id is None:
                    silent_for = HEARTBEAT_TIMEOUT + 1
                else:
                    silent_for = time.time() - self.s.last_heartbeat
            if silent_for > HEARTBEAT_TIMEOUT:
                self.log(f"[CONS] leader silencieux depuis {silent_for:.1f}s -> élection")
                self.start_election()
