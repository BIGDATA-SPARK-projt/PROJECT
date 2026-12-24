# Membre 5 · Détection collective avec Neo4j

**Question métier** — Plusieurs clients ordinaires utilisent-ils le même
appareil pour payer chez le même commerçant en moins d'une heure ?

À 08 h 34 UTC, `TX-0035` est le troisième paiement de clients différents sur
`D-207` chez `M-184`. Le modèle donne 26,12 %. La règle de partage donne
90 % et déclenche une alerte au seuil de 65 %. Le tableau de bord permet de
retrouver les deux opérations précédentes.

[Rapport mesuré](examples/report.md) · [Dashboard à télécharger](examples/dashboard.html) ·
[Résultats JSON](examples/metrics.json) · [Exemples de sorties](examples/cases.jsonl)

## Lancer la démonstration

Depuis le dépôt, entrer dans `graph/`. Il faut Python 3.11 et une instance
Neo4j 5.26.12 Community. Docker Compose permet d'en démarrer une en local.
Le mot de passe choisi au premier lancement reste associé au volume Neo4j.
Garder la même valeur aux lancements suivants.

**Windows PowerShell**

```powershell
Set-Location graph
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:NEO4J_PASSWORD = Read-Host -MaskInput "Mot de passe Neo4j (8 caractères minimum)"
docker compose up -d --wait
.\.venv\Scripts\python.exe -m fraud_graph demo
Invoke-Item .\run\demo\dashboard.html
```

`-MaskInput` nécessite PowerShell 7.1 ou plus récent. Sous Windows PowerShell
5.1, utiliser `$env:NEO4J_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host -AsSecureString 'Mot de passe Neo4j')).Password`.

**Linux, WSL ou macOS avec Bash**

```bash
cd graph
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
read -rsp 'Mot de passe Neo4j (8 caractères minimum) ' NEO4J_PASSWORD
export NEO4J_PASSWORD
docker compose up -d --wait
python -m fraud_graph demo
```

Pour une base existante, omettre la commande Docker et définir
`NEO4J_URI` (par défaut `bolt://127.0.0.1:7687`), `NEO4J_USER` et
`NEO4J_DATABASE` (par défaut `neo4j`) ainsi que `NEO4J_PASSWORD`.
L'utilisateur doit pouvoir créer les contraintes et écrire dans cette base.
N'utiliser que des données synthétiques.

Ouvrir `run/demo/dashboard.html` dans le navigateur. Choisir l'appareil
`D-207`, puis l'opération `TX-0035`. Inspecter ensuite le terminal légitime
`D-216` et le commerçant `M-156` qui ne déclenche pas d'alerte à lui seul.
Les commandes ci-dessous utilisent le Python de l'environnement virtuel.

## Résultats du scénario contrôlé

| Méthode au seuil de 0,65 | Fraudes alertées sur 28 | Fausses alertes | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|
| Modèle tabulaire | 5 | 1 | 83,33 % | 17,86 % | 29,41 % |
| Modèle + graphe | 12 | 3 | 80,00 % | 42,86 % | 55,81 % |

**3 des 4 motifs** ont été repérés, dont un sous le seuil. Trois des six
groupes signalés correspondent à une injection. Le quatrième motif est trop
lent pour la fenêtre. Parmi les 21 paiements des motifs, seuls 9 portent un
signal au moment du score. Les deux alertes supplémentaires incorrectes
proviennent du partage légitime de `D-216`.

Le modèle `demo-logit-1.0` est une régression logistique entraînée sur
1 440 paiements antérieurs. Le générateur de l'équipe et le modèle du membre 3
étaient absents de cette branche. Le scénario contrôlé mesure le comportement
des règles sur ces injections. On peut rejouer la comparaison sur le flux de
l'équipe dès que les scores et les labels de test sont disponibles.

- [Scénario, entraînement et limites](docs/scenario.md)
- [Modèle Neo4j, Cypher, règles et paramètres](docs/graph.md)
- [Définition des mesures](docs/evaluation.md)

## Intégrer les paiements du membre 2 et le scoring du membre 3

Le traitement est un **batch** sur un lot complet et figé. Il accepte une
zone Parquet Spark ou un fichier JSONL UTF-8 par entrée. Exemple de rejeu avec
les fichiers produits par la démo, sans accès aux labels pendant le scoring.

```bash
python -m fraud_graph run --transactions run/demo/curated.jsonl --scores run/demo/scores.jsonl --out run/replay
python -m fraud_graph evaluate --enriched run/replay/enriched.jsonl --labels run/demo/labels.jsonl --out run/eval
```

Pour les données de l'équipe, remplacer les entrées de `run` par le chemin
`../data/lake/curated` et les scores de la même période. La zone suit le
[contrat Spark du membre 2](https://github.com/BIGDATA-SPARK-projt/PROJECT/blob/37bb45c47e05d25a2abbcc0d0edd97c292790cf0/docs/data_contract.md).
Un export JSONL de `transactions-scored` convient aussi. Pour une zone HDFS,
utiliser une copie Parquet locale des partitions finalisées ou une URI
`hdfs://` avec PyArrow configuré pour libhdfs. Les fichiers de contrôle
commençant par `_` et les répertoires de staging commençant par `.` sont ignorés.

| Entrée | Champs |
|---|---|
| Paiement préparé | `schema_version="1.0"`, `transaction_id`, `event_time` ISO avec fuseau ou timestamp Spark UTC, `customer_id`, `merchant_id`, `device_id`, `amount`, `currency`, `country` ou `location`, `channel` |
| Provenance facultative | `source_topic` ou `source`, `source_partition`, `source_offset` |
| Score | `transaction_id`, `model_version`, `feature_version`, `fraud_score` entre 0 et 1. Les identifiants supplémentaires et l'heure sont vérifiés s'ils sont fournis. `window_features` est un objet plat numérique ou booléen facultatif. |
| Évaluation hors ligne | Une ligne par `transaction_id`, `is_fraud` booléen ou 0/1 et, si disponible, `injected_group` identifiant du motif ou null |

Les doublons identiques après projection sont dédupliqués. Un conflit, une
entrée invalide ou un score manquant interrompt le lot avant Neo4j. Corriger
la source indiquée dans `invalid.jsonl`, puis rejouer. Ne consommer les
résultats qu'après succès de la commande et présence du statut `complete`
dans `summary.json`. Utiliser un dossier par lot, sans écritures concurrentes.

### Sorties pour le stockage et l'investigation

| Fichier dans le dossier de sortie | Usage |
|---|---|
| `enriched.jsonl` | Une ligne par paiement, scores séparés, compteurs, motif, seuil et décision. Jointure par `transaction_id` et recherche par `customer_id`. |
| `alerts.jsonl` | Sous-ensemble au-dessus du seuil ou à égalité, avec `alert_id` stable. |
| `dashboard.html` | Vue autonome hors ligne. Le graphe affiche jusqu'à six voisins par côté. Le tableau conserve toute la fenêtre du groupe. |
| `summary.json` | Empreinte du lot, paramètres, volumes, temps de lecture et scoring jusqu'à la décision, hors export, Kafka et évaluation. |
| `report.md`, `metrics.json` | Comparaison après jointure avec les labels, via `demo` ou `evaluate`. |

Ajouter `--kafka localhost:9092` à `run` pour envoyer les alertes à
`fraud-alerts` sur un broker de développement avec le topic déjà créé.
La clé UTF-8 est `customer_id`. Le message JSON contient les en-têtes associés
`schema_version`, `transaction_id` et `alert_id`, aussi transmis comme headers.
Le producteur attend les accusés de réception. Un rejeu entre sessions peut
rediffuser une alerte. Dédupliquer par `alert_id` côté consommateur. Ce lot
émet les décisions finales, y compris celles du modèle seul. Si le membre 3
publie déjà les siennes, conserver l'export local ou coordonner un seul
producteur final afin d'éviter deux notifications pour le même paiement.

## Tests, reprise et arrêt

La vérification locale sous Windows avec Python 3.11, Java 17, Neo4j
Community 5.26.12 et Kafka 3.9.1 en mode KRaft a fait passer **31 tests**
avec les deux services actifs. Le rejeu JSONL a produit les mêmes scores,
alertes, vue HTML, rapport et métriques octet par octet. Les 15 messages
relus sur le topic local `fraud-alerts` correspondaient à `alerts.jsonl`.

Sur le [lot de démonstration](examples/summary.json) déjà chargé, la lecture
et le calcul des 320 décisions ont pris 0,7797 s, soit 410,44 paiements/s.
Cette mesure ponctuelle après les tests exclut le démarrage de la base,
l'apprentissage, les exports et Kafka. Elle ne mesure pas un débit soutenu.
La configuration Compose a été validée par `docker compose config`. Les
tests ont utilisé les distributions locales des serveurs.

```bash
python -m unittest discover -s tests -v
docker compose down
```

Les deux tests Neo4j s'activent avec `NEO4J_PASSWORD` et les mêmes paramètres
que le pipeline. Le test Kafka s'active avec `KAFKA_TEST_BOOTSTRAP_SERVERS`
sur un broker dédié avec le topic `fraud-alerts-test` déjà créé. Les tests
n'effacent aucune base. Le mode sans service teste les contrats, le Parquet,
les règles, le producteur simulé, le scénario, la vue et les mesures.

En cas d'échec de connexion, consulter `docker compose ps` puis
`docker compose logs neo4j`. Vérifier les ports 7474 et 7687 et le mot de
passe initial du volume. Après interruption, relancer exactement le même lot.
`MERGE` réutilise les nœuds de la même empreinte. La commande
`docker compose down` conserve les données du volume.
