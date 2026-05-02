"""Serveur gRPC d'un nœud distribué (consensus + mutex + exécution).

Usage :
  python -m src.node --id 1 --port 50051 \
        --peers 2:localhost:50052,3:localhost:50053
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from concurrent import futures
from pathlib import Path
from typing import Dict

import grpc

from .consensus import Consensus, ConsensusState, Peer, HEARTBEAT_TIMEOUT
from .mutex import DistributedMutex
from .pb import node_pb2, node_pb2_grpc
from .tasks import execute


def _setup_logger(node_id: int) -> logging.Logger:
    log_dir = Path(__file__).resolve().parent.parent / "logs"
    log_dir.mkdir(exist_ok=True)
    fmt = logging.Formatter("%(asctime)s [node%(node_id)s] %(message)s")
    logger = logging.getLogger(f"node{node_id}")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fh = logging.FileHandler(log_dir / f"node{node_id}.log")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    extra = {"node_id": node_id}
    return logging.LoggerAdapter(logger, extra)  # type: ignore[return-value]


class NodeServicer(node_pb2_grpc.NodeServicer):
    def __init__(self, node_id: int, peers: Dict[int, Peer], log) -> None:
        self.id = node_id
        self.log = log
        self.consensus = Consensus(
            ConsensusState(self_id=node_id, peers=peers),
            log=lambda m: log.info(m),
        )
        self.mutex = DistributedMutex(
            self_id=node_id,
            peers={pid: p.addr for pid, p in peers.items()},
            log=lambda m: log.info(m),
        )
        self.peers = peers

    # ---------- gRPC : client ----------

    def SubmitTask(self, req: node_pb2.TaskRequest, ctx) -> node_pb2.TaskResponse:
        self.log.info(
            f"[TASK] reçu {req.task_id} op={req.op} de client{req.client_id}"
        )

        # Si on n'est pas leader, redirige vers le leader (en attendant l'élection).
        leader = self._await_leader(timeout=HEARTBEAT_TIMEOUT * 2)
        if leader is None:
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error="aucun leader disponible",
                executed_by=0, leader_id=0,
            )
        if leader != self.id:
            self.log.info(f"[TASK] redirection vers leader node{leader}")
            return self._forward(leader, req)

        return self._execute_locally(req)

    def ForwardTask(self, req: node_pb2.TaskRequest, ctx) -> node_pb2.TaskResponse:
        # Reçu d'un autre nœud : on n'exécute que si on est leader.
        if self.consensus.s.is_leader():
            return self._execute_locally(req)
        # Cas rare (changement de leader pendant la redirection) : on retransmet.
        leader = self._await_leader(timeout=HEARTBEAT_TIMEOUT * 2)
        if leader is None or leader == self.id:
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error="boucle de redirection",
                executed_by=0, leader_id=0,
            )
        return self._forward(leader, req)

    # ---------- gRPC : consensus ----------

    def Heartbeat(self, req, ctx):    return self.consensus.on_heartbeat(req)
    def Election(self, req, ctx):     return self.consensus.on_election(req)
    def Coordinator(self, req, ctx):  return self.consensus.on_coordinator(req)

    # ---------- gRPC : mutex ----------

    def RequestLock(self, req, ctx):  return self.mutex.handle_request(req)
    def ReleaseLock(self, req, ctx):  return self.mutex.handle_release(req)

    # ---------- helpers ----------

    def _await_leader(self, timeout: float):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.consensus.s.lock:
                ldr = self.consensus.s.leader_id
            if ldr is not None:
                return ldr
            time.sleep(0.1)
        return None

    def _forward(self, leader_id: int, req: node_pb2.TaskRequest):
        peer = self.peers.get(leader_id)
        if peer is None:
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error=f"leader node{leader_id} introuvable",
                executed_by=0, leader_id=leader_id,
            )
        try:
            ch = grpc.insecure_channel(peer.addr)
            stub = node_pb2_grpc.NodeStub(ch)
            return stub.ForwardTask(req, timeout=15.0)
        except grpc.RpcError as e:
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error=f"redirection échouée: {e.code().name}",
                executed_by=0, leader_id=leader_id,
            )

    def _execute_locally(self, req: node_pb2.TaskRequest) -> node_pb2.TaskResponse:
        self.log.info(f"[TASK] {req.task_id} : acquisition du verrou distribué...")
        if not self.mutex.acquire(req.task_id, timeout=10.0):
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error="verrou distribué non obtenu",
                executed_by=self.id, leader_id=self.id,
            )
        try:
            self.log.info(f"[TASK] {req.task_id} : exécution op={req.op}")
            result = execute(req.op, list(req.args), req.payload)
            self.log.info(f"[TASK] {req.task_id} : terminé -> {result}")
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=True, result=result,
                executed_by=self.id, leader_id=self.id,
            )
        except Exception as e:
            return node_pb2.TaskResponse(
                task_id=req.task_id, ok=False,
                error=str(e), executed_by=self.id, leader_id=self.id,
            )
        finally:
            self.mutex.release(req.task_id)


def parse_peers(spec: str) -> Dict[int, Peer]:
    out: Dict[int, Peer] = {}
    if not spec:
        return out
    for chunk in spec.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        pid, host, port = chunk.split(":")
        out[int(pid)] = Peer(id=int(pid), addr=f"{host}:{port}")
    return out


def serve(node_id: int, port: int, peers: Dict[int, Peer]) -> None:
    log = _setup_logger(node_id)
    log.info(f"démarrage sur :{port}, pairs = {[(p.id, p.addr) for p in peers.values()]}")

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
    servicer = NodeServicer(node_id, peers, log)
    node_pb2_grpc.add_NodeServicer_to_server(servicer, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()

    servicer.consensus.start()

    stop_event = threading.Event()

    def _shutdown(signum, frame):
        log.info(f"signal {signum} reçu, arrêt...")
        servicer.consensus.stop()
        server.stop(grace=1.0)
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)
    stop_event.wait()
    log.info("arrêté")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", type=str, default="",
                    help="liste id:host:port séparés par des virgules")
    args = ap.parse_args()
    serve(args.id, args.port, parse_peers(args.peers))


if __name__ == "__main__":
    main()
