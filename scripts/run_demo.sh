#!/usr/bin/env bash
# Lance 3 nœuds, attend l'élection, envoie quelques tâches, tue le leader,
# et vérifie qu'un nouveau leader prend la suite.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
source .venv/bin/activate

mkdir -p logs
: > logs/node1.log; : > logs/node2.log; : > logs/node3.log

PEERS_1="2:localhost:50052,3:localhost:50053"
PEERS_2="1:localhost:50051,3:localhost:50053"
PEERS_3="1:localhost:50051,2:localhost:50052"

python -m src.node --id 1 --port 50051 --peers "$PEERS_1" >/dev/null 2>&1 &
P1=$!
python -m src.node --id 2 --port 50052 --peers "$PEERS_2" >/dev/null 2>&1 &
P2=$!
python -m src.node --id 3 --port 50053 --peers "$PEERS_3" >/dev/null 2>&1 &
P3=$!

cleanup() { kill $P1 $P2 $P3 2>/dev/null || true; }
trap cleanup EXIT

echo "==> attente élection..."
sleep 4

echo "==> 5 tâches via nœuds aléatoires"
python -m src.client --op SUM  --args 1,2,3,4,5 --repeat 1
python -m src.client --op FACT --args 8         --repeat 1
python -m src.client --op ECHO --payload "salut" --repeat 1
python -m src.client --op SUM  --args 10,20,30  --repeat 1
python -m src.client --op FACT --args 12        --repeat 1

echo
echo "==> on tue le leader (node1) pour tester le failover"
kill $P1 2>/dev/null || true
sleep 5

echo "==> 3 tâches après mort du leader"
python -m src.client --op ECHO --payload "après-failover" --repeat 1
python -m src.client --op SUM  --args 100,200             --repeat 1
python -m src.client --op FACT --args 6                   --repeat 1

echo
echo "==> verrou : envoi concurrent du même task_id sur deux nœuds"
python -m src.client --op SLEEP --args 2 --task-id "duplicate-X" --repeat 2
