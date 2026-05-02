# Reparti — Mini orchestrateur distribué

Petit système distribué en Python + gRPC :

* **Consensus** (Bully inversé : le plus petit `id` alive est leader)
* **Exclusion mutuelle distribuée** (Ricart & Agrawala) sur la clé de tâche
* **Tolérance aux pannes** (heartbeats + ré-élection)
* **Communication** par gRPC / Protobuf

> 📘 Voir [`EXPLICATION.md`](EXPLICATION.md) pour le document de soutenance détaillé.

## Démarrage rapide

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
bash scripts/gen_proto.sh
bash scripts/run_demo.sh        # lance 3 nœuds + scénario complet
```

## Lancement manuel

```bash
# Un nœud par terminal :
python -m src.node --id 1 --port 50051 --peers "2:localhost:50052,3:localhost:50053"
python -m src.node --id 2 --port 50052 --peers "1:localhost:50051,3:localhost:50053"
python -m src.node --id 3 --port 50053 --peers "1:localhost:50051,2:localhost:50052"

# Client (choisit un nœud au hasard) :
python -m src.client --op SUM  --args 1,2,3,4,5
python -m src.client --op FACT --args 10
python -m src.client --op ECHO --payload "hello"
python -m src.client --op SLEEP --args 2 --task-id "dup"   # tester le mutex
```

## Structure

```
proto/node.proto       # contrat gRPC unique (client + inter-nœuds)
src/
  consensus.py         # élection (Bully inversé) + heartbeats
  mutex.py             # Ricart & Agrawala
  tasks.py             # exécution (ECHO, SUM, FACT, SLEEP)
  node.py              # serveur gRPC, assemble les modules
  client.py            # CLI client (choix aléatoire d'un nœud)
  pb/                  # stubs générés par scripts/gen_proto.sh
scripts/               # gen_proto.sh, run_demo.sh
logs/                  # un fichier par nœud (créé au runtime)
```

## Démonstrations clés

* **Redirection vers le leader** : un client envoie sur node2, mais le résultat indique `executed_by=node1` → preuve que la requête a été redirigée.
* **Failover** : on tue node1, après ~3 s node2 devient leader, les nouveaux clients sont servis en `executed_by=node2`.
* **Verrou distribué** : deux clients envoient simultanément la même `task_id` avec `--op SLEEP --args 2` ; le second met ~4 s (~2 s d'attente + ~2 s d'exécution) → preuve de sérialisation.
