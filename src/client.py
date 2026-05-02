"""Client CLI : envoie une tâche à un nœud aléatoire de la liste.

Exemples :
  python -m src.client --op ECHO --payload "hello"
  python -m src.client --op SUM --args 1,2,3,4,5
  python -m src.client --op FACT --args 10
  python -m src.client --op SLEEP --args 2 --task-id mon-id
"""

from __future__ import annotations

import argparse
import random
import sys
import time
import uuid
from typing import List

import grpc

from .pb import node_pb2, node_pb2_grpc

DEFAULT_NODES = [
    "localhost:50051",
    "localhost:50052",
    "localhost:50053",
]


def submit(addr: str, req: node_pb2.TaskRequest, timeout: float = 30.0) -> node_pb2.TaskResponse:
    ch = grpc.insecure_channel(addr)
    stub = node_pb2_grpc.NodeStub(ch)
    return stub.SubmitTask(req, timeout=timeout)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", default=",".join(DEFAULT_NODES),
                    help="liste host:port séparés par des virgules")
    ap.add_argument("--op", default="ECHO", choices=["ECHO", "SUM", "FACT", "SLEEP"])
    ap.add_argument("--args", default="", help="arguments numériques, ex: 1,2,3")
    ap.add_argument("--payload", default="hello world")
    ap.add_argument("--task-id", default="")
    ap.add_argument("--client-id", type=int, default=42)
    ap.add_argument("--repeat", type=int, default=1, help="nombre d'envois")
    ap.add_argument("--seed", type=int, default=None)
    a = ap.parse_args()

    if a.seed is not None:
        random.seed(a.seed)
    nodes: List[str] = [n.strip() for n in a.nodes.split(",") if n.strip()]
    nums = [int(x) for x in a.args.split(",") if x.strip()] if a.args else []

    for i in range(a.repeat):
        target = random.choice(nodes)
        task_id = a.task_id or f"t-{uuid.uuid4().hex[:8]}"
        req = node_pb2.TaskRequest(
            task_id=task_id, op=a.op, args=nums,
            payload=a.payload, client_id=a.client_id,
        )
        t0 = time.time()
        try:
            rep = submit(target, req)
        except grpc.RpcError as e:
            print(f"[#{i+1}] {target} ERREUR: {e.code().name} - {e.details()}", file=sys.stderr)
            continue
        dt = (time.time() - t0) * 1000
        status = "OK" if rep.ok else "KO"
        print(
            f"[#{i+1}] -> {target}  task={task_id}  {status}  "
            f"exécuté_par=node{rep.executed_by}  leader=node{rep.leader_id}  "
            f"({dt:.0f} ms)  result={rep.result!r}  err={rep.error!r}"
        )


if __name__ == "__main__":
    main()
