# Du paiement au groupe suspect

## Pourquoi Neo4j

Une investigation part d'un paiement et doit retrouver qui a utilisé le même
appareil, chez quels commerçants et à quelles heures. Neo4j permet d'exécuter
ces parcours en Cypher, puis de les explorer dans le navigateur de la base.
Le connecteur lit la zone Parquet produite par Spark. Le prototype utilise un
seul moteur de graphe et n'exige aucun module GDS ou APOC.

```mermaid
flowchart LR
  C[FGCustomer] -->|PAID| P[FGPayment]
  P -->|USING| D[FGDevice]
  P -->|AT_MERCHANT| M[FGMerchant]
```

Le nœud de paiement représente une relation ternaire. Il évite d'attribuer par
erreur l'appareil d'un achat au commerçant d'un autre achat du même client.
Chaque nœud porte une clé unique composée de `snapshot` et de `id`. Pour
`FGPayment`, `id` vaut `transaction_id`. Les trois relations portent
l'instant UTC `at`. `PAID` conserve aussi `amount` et `currency`. Le paiement
conserve le montant, la devise, le canal, le pays et les coordonnées de la source.

Le [chargement](../fraud_graph/graph.py) calcule une empreinte SHA-256 sur les
paiements projetés, classés par heure puis identifiant, sans les scores ni les
labels. Les écritures paramétrées se font par blocs de 500 avec `MERGE`.
Un lot corrigé ou étendu reçoit sa propre empreinte. Les anciens lots n'ajoutent
aucun voisin à l'analyse courante. Une modification de seuil réutilise le même
graphe. Les décisions sont exportées par paiement pour éviter d'écraser
l'historique des expériences de scoring.

## Calcul au temps de l'événement

Pour un paiement à l'instant t, l'historique est **[t − 60 min, t[**. On ajoute
uniquement le paiement courant. Deux événements au même instant ne se voient
pas. Le client courant est compté exactement une fois, même s'il est déjà dans
l'historique. Les sous-requêtes comptent les clients distincts, indépendamment
du nombre de paiements, sans produit cartésien entre les deux voisinages.

| Indicateur | Voisinage | Règle par défaut | Risque |
|---|---|---|---:|
| `merchant_customers` | Clients du commerçant | Au moins 5 | 0,40 |
| `device_customers` | Clients de l'appareil | Au moins 3 | 0,72 |
| `pair_customers` | Clients du même couple appareil et commerçant | Au moins 3 | 0,90 |

Les trois indicateurs mesurent le degré distinct d'une étoile ou l'intersection
de deux étoiles. La règle retient le maximum, avec zéro sans signal. En cas de
cumul, le groupe principal est l'appareil et les raisons conservent tous les
signaux actifs. Le préfixe de `group_id` distingue `device:` et `merchant:`.
Le regroupement porte sur un même identifiant au sein du lot. Un groupe
peut ainsi rassembler des épisodes séparés dans le temps.

Le [moteur de décision](../fraud_graph/rules.py) conserve le score du modèle
dans `fraud_score`. Il calcule `combined_score = max(fraud_score, graph_risk)`.
Un groupe seul ne peut donc jamais annuler une alerte du modèle. Le maximum
évite de sommer des indices corrélés. Il constitue un indice de priorité.
Les paliers sont des hypothèses pédagogiques, sans calibration probabiliste.

- **HIGH** si `combined_score >= threshold`. L'identifiant stable est
  `graph-v1:<transaction_id>`.
- **REVIEW** pour un groupe à examiner sous le seuil.
- **LOW** dans les autres cas.

Le seuil de 0,65 maintient la forte fréquentation d'une boutique en simple
revue. La réutilisation d'un appareil par trois clients différents suffit en
revanche à alerter. Le partage de terminaux légitimes explique la principale
limite observée. Les seuils restent à choisir sur une validation antérieure
avant toute nouvelle évaluation.

| Option de `run` ou `demo` | Défaut | Effet |
|---|---:|---|
| `--minutes` | 60 | Profondeur de l'historique en minutes |
| `--device-min` | 3 | Clients distincts requis pour l'appareil et le couple |
| `--merchant-min` | 5 | Clients distincts requis pour le commerçant |
| `--threshold` | 0,65 | Seuil commun, par exemple `--threshold 0.75` |

## Refaire l'investigation en Cypher

Ouvrir [Neo4j Browser](http://localhost:7474) et remplacer la valeur du
paramètre par le champ `snapshot` de `summary.json`. Pour la démonstration,
la requête suivante retrouve trois paiements, trois clients, un appareil
et un commerçant au moment de la première alerte de l'étoile.

```cypher
:param lot => 'e79184c7d8a4ffaf54b40f0d37e0776fc3f94b367540e8efdbe2e191689494fe'
```

```cypher
MATCH (p:FGPayment {snapshot: $lot, id: 'TX-0035'})-[:USING]->(d:FGDevice)
MATCH path = (c:FGCustomer)-[:PAID]->(q:FGPayment)-[:USING]->(d)
MATCH shop = (q)-[:AT_MERCHANT]->(m:FGMerchant)
WHERE q = p OR (q.at >= p.at - duration('PT60M') AND q.at < p.at)
RETURN path, shop, q.at AS instant
ORDER BY instant
```

Les premiers paiements `TX-0031` et `TX-0033` expliquent le troisième.
Leur propre score reste inchangé. La concentration de fraude d'un groupe est
mesurée uniquement lors de [l'évaluation différée](evaluation.md).
Aucune vérité terrain ne sert à sélectionner les voisins.

## Limites et exploitation

Le calcul reconstruit un lot complet en temps événementiel. Un retard
corrigé par un nouveau lot peut modifier les décisions postérieures à cet
événement. Cette reconstitution suppose que le passé est arrivé au moment du
calcul. Elle ne mesure pas la latence réelle du streaming. Au début d'un lot,
l'historique est vide. Pour étudier une période précise, inclure l'heure
précédente puis évaluer uniquement la période visée avec ses labels alignés.

Les deux entrées, les scores et les résultats tiennent en mémoire côté
Python. La taille d'un voisinage populaire domine le coût des parcours. Les
empreintes distinctes conservent des copies du graphe. Pour une démonstration,
utiliser des lots bornés et une base dédiée. Pour un déploiement continu, il
faudrait définir une rétention des instantanés, traiter les retards par
watermark et mesurer la charge sur la distribution réelle des degrés.
