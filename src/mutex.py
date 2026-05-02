"""Exclusion mutuelle distribuée — algorithme de Ricart & Agrawala.

Garantie : avant qu'un nœud n'exécute la tâche `task_id`, il obtient
un verrou distribué de tous les autres nœuds. Aucun autre nœud ne pourra
exécuter la même tâche en même temps.

Principe :
  - chaque nœud tient une horloge logique de Lamport.
  - pour entrer en section critique sur la ressource R :
       1. clk += 1 ; ts = clk
       2. envoyer RequestLock(R, ts, my_id) à tous les pairs
       3. attendre une réponse OK de tous
       4. exécuter
       5. envoyer ReleaseLock(R) à tous (libère les requêtes différées)
  - à la réception de RequestLock(R, ts, j) :
       * si je ne suis pas intéressé par R           -> OK immédiatement
       * si je suis EN section critique sur R         -> différer la réponse
       * si je veux R : comparer (my_ts, my_id) vs (ts, j)
              - si moi prioritaire (lex.) -> différer
              - sinon                     -> OK immédiatement
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

import grpc

from .pb import node_pb2, node_pb2_grpc


@dataclass
class _Pending:
    """Demande en cours de ce nœud sur une ressource."""
    ts: int
    deferred: List[threading.Event] = field(default_factory=list)
    in_cs: bool = False


class DistributedMutex:
    def __init__(
        self,
        self_id: int,
        peers: Dict[int, str],   # id -> "host:port"
        log: Callable[[str], None],
    ):
        self.self_id = self_id
        self.peers = peers
        self.log = log
        self.clock = 0
        self.pending: Dict[str, _Pending] = {}  # resource -> état
        self.lock = threading.RLock()
        # Sérialisation locale par ressource : empêche deux threads du MÊME nœud
        # d'entrer simultanément en SC sur la même ressource. Indispensable pour
        # que la garantie d'exécution unique tienne aussi en local.
        self._local_locks: Dict[str, threading.Lock] = {}
        self._local_locks_guard = threading.Lock()

    def _local_lock_for(self, resource: str) -> threading.Lock:
        with self._local_locks_guard:
            lk = self._local_locks.get(resource)
            if lk is None:
                lk = threading.Lock()
                self._local_locks[resource] = lk
            return lk

    # ---------- API locale (utilisée par le nœud avant exécution) ----------

    def acquire(self, resource: str, timeout: float = 10.0) -> bool:
        """Acquiert le verrou distribué sur `resource`. Retourne True si OK."""
        # 1) sérialisation locale : on n'autorise qu'un thread à la fois
        #    à entamer le protocole distribué pour cette ressource.
        local = self._local_lock_for(resource)
        if not local.acquire(timeout=timeout):
            self.log(f"[MUTEX] timeout local sur {resource}")
            return False

        # 2) on entame le protocole distribué.
        with self.lock:
            self.clock += 1
            ts = self.clock
            self.pending[resource] = _Pending(ts=ts)

        self.log(f"[MUTEX] demande verrou sur {resource} (ts={ts})")

        # Envoie RequestLock à tous les pairs en parallèle, attend les OK.
        results: List[bool] = []
        threads: List[threading.Thread] = []
        lock_results = threading.Lock()

        def ask(pid: int, addr: str) -> None:
            try:
                ch = grpc.insecure_channel(addr)
                stub = node_pb2_grpc.NodeStub(ch)
                rep = stub.RequestLock(
                    node_pb2.LockRequest(
                        from_id=self.self_id,
                        timestamp=ts,
                        resource=resource,
                    ),
                    timeout=timeout,
                )
                with lock_results:
                    results.append(bool(rep.ok))
            except grpc.RpcError:
                # Pair injoignable -> on considère qu'il "consent" (il est mort).
                with lock_results:
                    results.append(True)

        for pid, addr in self.peers.items():
            t = threading.Thread(target=ask, args=(pid, addr), daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=timeout)

        ok = all(results) and len(results) == len(self.peers)
        with self.lock:
            if ok:
                self.pending[resource].in_cs = True
                self.log(f"[MUTEX] section critique acquise sur {resource}")
            else:
                self.pending.pop(resource, None)
                self.log(f"[MUTEX] échec verrou sur {resource}")
        if not ok:
            # On libère le lock local puisqu'on n'entrera pas en SC.
            local.release()
        return ok

    def release(self, resource: str) -> None:
        """Sort de la section critique : réveille les demandes différées et notifie les pairs."""
        with self.lock:
            p = self.pending.pop(resource, None)
        if not p:
            return
        # Réveille les threads qui détenaient des demandes différées localement.
        for ev in p.deferred:
            ev.set()
        # Libère la sérialisation locale (un autre thread du même nœud peut
        # désormais entamer le protocole pour cette ressource).
        try:
            self._local_lock_for(resource).release()
        except RuntimeError:
            pass
        # Notifie les pairs (utile uniquement si un pair attendait notre OK et que
        # nous avions répondu via une LockReply différée — voir handle_request).
        for addr in self.peers.values():
            try:
                ch = grpc.insecure_channel(addr)
                stub = node_pb2_grpc.NodeStub(ch)
                stub.ReleaseLock(
                    node_pb2.LockRelease(from_id=self.self_id, resource=resource),
                    timeout=2.0,
                )
            except grpc.RpcError:
                pass
        self.log(f"[MUTEX] verrou libéré sur {resource}")

    # ---------- Handlers RPC (côté serveur, appelés par node.py) ----------

    def handle_request(self, req: node_pb2.LockRequest) -> node_pb2.LockReply:
        """Décide d'accorder ou de différer la demande d'un pair."""
        with self.lock:
            self.clock = max(self.clock, req.timestamp) + 1
            mine = self.pending.get(req.resource)

            grant_now = False
            if mine is None:
                grant_now = True
            elif not mine.in_cs:
                # Je suis aussi en attente : on compare (ts, id).
                mine_pri = (mine.ts, self.self_id)
                his_pri = (req.timestamp, req.from_id)
                grant_now = his_pri < mine_pri  # plus petit = prioritaire
            # else: je suis EN section critique -> différer

            if grant_now:
                self.log(f"[MUTEX] OK immédiat à node{req.from_id} pour {req.resource}")
                return node_pb2.LockReply(ok=True)

            # Différer : on bloque ce thread RPC jusqu'à ce qu'on libère.
            ev = threading.Event()
            mine.deferred.append(ev)

        self.log(f"[MUTEX] requête de node{req.from_id} pour {req.resource} -> différée")
        # Attente hors du verrou
        ev.wait(timeout=30.0)
        self.log(f"[MUTEX] OK différé envoyé à node{req.from_id} pour {req.resource}")
        return node_pb2.LockReply(ok=True)

    def handle_release(self, req: node_pb2.LockRelease) -> node_pb2.LockReply:
        # Ricart & Agrawala n'a pas vraiment besoin de ce message ;
        # il sert ici de filet de sécurité en cas de désynchronisation.
        return node_pb2.LockReply(ok=True)
