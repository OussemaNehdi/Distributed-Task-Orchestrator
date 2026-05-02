# Reparti — Mini orchestrateur distribué

> Document de soutenance / fiche de discussion avec l'enseignant.
> Tout le projet tient en ~500 lignes de Python pour pouvoir être
> expliqué de bout en bout.

---

## 1. Ce que demande le sujet

| Exigence | Implémentation |
|---|---|
| Tâches envoyées par un client | Client gRPC `src/client.py` qui choisit **un seul nœud au hasard** dans une liste configurable |
| Plusieurs nœuds qui se répartissent les tâches | 3 nœuds (`Node1:50051`, `Node2:50052`, `Node3:50053`) configurables en CLI |
| Cohérence globale via consensus | Élection de leader **type Bully inversé** (le plus petit `id` vivant gagne) |
| Exécution unique via exclusion mutuelle | Verrou distribué **Ricart & Agrawala** sur la clé `task_id` |
| Tolérance aux pannes + log | Heartbeat + détection silence + ré-élection ; logs par nœud dans `logs/nodeX.log` |
| Communication rapide | gRPC (Protobuf) — `proto/node.proto` |

---

## 2. Architecture en une image

```
              ┌─────────┐  random pick  ┌─────────┐
              │ Client  │──────────────▶│ Node X  │
              └─────────┘               └────┬────┘
                                             │ si pas leader → ForwardTask
                                             ▼
                                         ┌─────────┐
                                         │ Leader  │ ← élu par consensus
                                         └────┬────┘
                                              │ RequestLock(task_id) à tous les autres
                                              │      (Ricart & Agrawala)
                                              ▼
                                         exécute la tâche
                                              │
                                              │ ReleaseLock + résultat
                                              ▼
                                            Client
```

Tous les nœuds exposent le **même service gRPC** (`Node` dans `proto/node.proto`).
Ils sont identiques au démarrage : seuls leur `id` et leur port diffèrent.

---

## 3. Communication — gRPC / Protobuf

Fichier : `proto/node.proto`

Le service `Node` regroupe **trois familles** de RPC :

1. **Client → nœud** : `SubmitTask`
2. **Nœud → leader** : `ForwardTask` (redirection)
3. **Inter-nœuds** :
   * `Heartbeat` / `Election` / `Coordinator` → consensus
   * `RequestLock` / `ReleaseLock` → exclusion mutuelle distribuée

Les messages (`TaskRequest`, `TaskResponse`, `LockRequest`, …) sont
typés en Protobuf, ce qui donne :

* sérialisation binaire compacte,
* contrat fort entre client et serveurs,
* possibilité d'utiliser un autre langage côté client sans changer le serveur.

Génération des stubs Python : `bash scripts/gen_proto.sh`.

---

## 4. Consensus — élection de leader

Fichier : `src/consensus.py`

### Variante choisie : **Bully inversé**
Le sujet demande « le nœud d'id le plus petit ». L'algorithme de Bully
classique élit le plus grand ; on inverse simplement la comparaison.

### Règles
1. Au démarrage, chaque nœud déclenche une élection.
2. Pour s'élire, un nœud envoie `Election()` à **tous les nœuds d'id < self.id**.
   * Si **au moins un** répond → on lui laisse la place (un plus petit existe).
   * Si **personne** ne répond → on se déclare leader et on broadcast `Coordinator(self.id, term)`.
3. Le leader émet un `Heartbeat` toutes les 1 s à tous les pairs.
4. Chaque follower vérifie qu'il a reçu un Heartbeat dans les 3 s.
   Sans nouvelle, il déclenche une nouvelle élection → tolérance aux pannes.

### Pourquoi c'est correct
- **Sûreté (au plus un leader par term)** : un nœud ne se déclare leader que si tous les `id` strictement plus petits sont injoignables. Si deux nœuds se croient leader simultanément (split-brain transitoire), le `term` croît et le `Coordinator` du plus petit `id` finit par s'imposer.
- **Vivacité** : tant qu'au moins un nœud est vivant, l'élection converge vers lui (le plus petit alive).

### Test
Dans la démo on tue node1 ; node2 (id=2, plus petit alive) devient leader, et les requêtes continuent à être servies.

```
[node3] [CONS] leader silencieux depuis 3.0s -> élection
[node3] [CONS] node3 déclenche une élection
[node3] [CONS] node2 est vivant -> il prend le relais
[node3] [CONS] Nouveau leader = node2 (term 5)
```

---

## 5. Exclusion mutuelle — Ricart & Agrawala

Fichier : `src/mutex.py`

### Pourquoi un mutex *en plus* du leader ?
Le leader sérialise déjà ses tâches localement. Mais le sujet demande
explicitement un verrou distribué pour empêcher l'exécution simultanée
de la **même tâche** par deux nœuds différents (cas pratique : split-brain
pendant une ré-élection, ou même tâche soumise deux fois en parallèle).

### Algorithme
Pour chaque ressource (ici la clé `task_id`) :

1. Le nœud incrémente son **horloge de Lamport** : `clk += 1; ts = clk`.
2. Il envoie `RequestLock(task_id, ts, my_id)` à **tous les autres** nœuds.
3. Il attend une réponse OK de **tous**. Un pair injoignable est compté
   comme « consentant » (sinon une panne unique bloquerait tout le système).
4. Section critique → exécution de la tâche.
5. À la sortie : `ReleaseLock` est diffusé et les requêtes différées
   sont libérées.

### Décision du destinataire
À la réception de `RequestLock(R, ts, j)` :

| État local | Réponse |
|---|---|
| Pas intéressé par `R` | OK immédiat |
| Déjà en SC sur `R` | différée (on bloque la RPC, on répondra à la sortie) |
| Aussi en attente sur `R` | comparer (ts, id) lexicographique : prioritaire = plus petit ; sinon différer |

Cet ordre est **strict** grâce au couple `(timestamp, node_id)` → pas d'égalité, donc pas d'interblocage.

### Sérialisation locale
Petit raffinement (`_local_lock_for`) : on tient en plus, par ressource, un
`threading.Lock` purement local. Sans ça, deux threads d'**un même nœud**
demandant la même ressource pourraient entrer simultanément en SC (chacun
voit les autres nœuds répondre OK indépendamment). Le lock local ferme cette
fenêtre.

### Test
Démo `dup-Z` : 2 clients envoient la *même* `task_id` au même instant avec un `SLEEP 2`.
- Client 1 : ~2 s
- Client 2 : ~4 s (a attendu la libération)

```
[node1] [MUTEX] section critique acquise sur dup-Z   ← #1
[node1] [TASK]  dup-Z : exécution op=SLEEP
[node1] [TASK]  reçu dup-Z (#2)                      ← second client
[node1] [TASK]  dup-Z : terminé -> slept 2s          ← #1 finit
[node1] [MUTEX] section critique acquise sur dup-Z   ← #2 prend la suite
```

---

## 6. Cycle de vie d'une requête

```
Client                Node Y (random)        Leader L          Pairs
  │  SubmitTask          │                      │                │
  ├─────────────────────▶│                      │                │
  │                      │  am I leader ?       │                │
  │                      │  no → ForwardTask    │                │
  │                      ├─────────────────────▶│                │
  │                      │                      │ acquire(task_id)
  │                      │                      ├──RequestLock──▶│
  │                      │                      │◀────OK ────────┤
  │                      │                      │ execute(op)
  │                      │                      │ release(task_id)
  │                      │                      ├──ReleaseLock──▶│
  │                      │◀──────────TaskResponse                │
  │◀─────────────────────┤                      │                │
```

Côté code :
* `SubmitTask` (client → nœud) — `src/node.py:NodeServicer.SubmitTask`
* Redirection — `_forward()`
* Acquisition + exécution + libération — `_execute_locally()`

---

## 7. Tolérance aux pannes

| Type de panne | Comportement |
|---|---|
| Un follower tombe | Le leader continue ; les RPC inter-nœuds échouent silencieusement vers ce follower. Pour le mutex, on considère qu'un pair injoignable a « consenti » (on ne veut pas qu'une panne unique bloque toutes les tâches). |
| Le leader tombe | Détection en ≤ 3 s (timeout heartbeat). Une élection redémarre. Le plus petit `id` vivant prend la suite. |
| Le client tombe | Aucun effet : il n'y a pas d'état persistant côté serveur. |
| Partition réseau | Le côté minoritaire élit son propre leader (transitoirement). Quand la partition se résout, un seul leader gagne (term plus élevé). Le verrou Ricart & Agrawala protège des doublons même pendant la transition. |

Logs : un fichier par nœud sous `logs/nodeX.log` avec horodatage,
préfixe (`[CONS]`, `[MUTEX]`, `[TASK]`) et niveau INFO partout.

---

## 8. Hypothèses / limites assumées

* **Partitionnement réseau réel** non testé (on simule juste des kills).
* La liste des pairs est **statique** (passée en CLI). Pas de découverte dynamique.
* Le mutex compte les pairs **injoignables comme consentants** : c'est le compromis
  habituel pour préserver la *liveness* en cas de panne, au prix d'un risque théorique
  de doublon si un pair est juste lent (pas vraiment mort). Acceptable pour un projet
  pédagogique ; pas pour de la prod.
* Aucune persistance disque : un redémarrage repart de zéro.

---

## 9. Comment lancer / tester

```bash
# 1. environnement
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. générer les stubs gRPC
bash scripts/gen_proto.sh

# 3. lancer les 3 nœuds + le scénario complet
bash scripts/run_demo.sh
```

Lancement manuel d'un seul nœud :
```bash
python -m src.node --id 1 --port 50051 --peers "2:localhost:50052,3:localhost:50053"
```

Envoi d'une tâche :
```bash
python -m src.client --op SUM --args 1,2,3,4,5
python -m src.client --op FACT --args 10
python -m src.client --op ECHO --payload "hello"
python -m src.client --op SLEEP --args 2 --task-id "dup-X"   # pour tester le verrou
```

---

## 10. Points clés à retenir pour la soutenance

1. **gRPC + Protobuf** : un seul `.proto` décrit toute la communication,
   client comme inter-nœuds. Compilation automatique en stubs Python.
2. **Bully inversé** : le plus petit `id` vivant est leader ;
   redirection automatique des requêtes reçues par un follower.
3. **Ricart & Agrawala** : exclusion mutuelle distribuée, basée sur une
   horloge de Lamport ; protection au niveau de la clé de tâche.
4. **Tolérance aux pannes** : démontrée en tuant le leader pendant la démo —
   ré-élection en < 4 s, requêtes servies juste après.
5. **Logs traçables** : on peut suivre dans `logs/nodeX.log` chaque
   élection, chaque acquisition de verrou, chaque exécution de tâche.

---

## 11. Questions probables de l'enseignant — pistes de réponse

* « Pourquoi ne pas avoir pris Raft ? »
  Raft est plus puissant (réplication d'un journal) mais inutile ici :
  on ne réplique que l'identité du leader. Bully (inversé) fait le travail
  en bien moins de code, et le sujet n'exige pas de réplication d'état.

* « Et si deux nœuds se croient leader en même temps ? »
  Le `term` augmente à chaque élection. Le `Coordinator` du nœud d'id plus
  petit, vu par les autres, finit par être adopté (term plus élevé écrase
  l'ancien). Pendant la fenêtre transitoire, le verrou distribué de
  Ricart & Agrawala empêche les deux leaders de traiter la même `task_id`.

* « Pourquoi le verrou distribué si seul le leader exécute ? »
  Pour la robustesse face aux split-brain et pour respecter le sujet
  (exécution unique garantie *même si* deux nœuds croient être leader).

* « Comment je sais qu'une tâche n'est pas exécutée 2 fois ? »
  La réponse `TaskResponse` contient `executed_by` (id du nœud) et `leader_id`.
  Les logs montrent un seul couple `[MUTEX] acquise / [TASK] terminé` par
  `task_id` à un instant donné.

* « Que se passe-t-il si tous les pairs sont morts ? »
  Le seul nœud vivant se déclare leader (aucun id plus petit ne répond),
  et il acquiert le verrou en zéro temps (pas de pair). Le système
  continue à servir, en mode mono-nœud.
