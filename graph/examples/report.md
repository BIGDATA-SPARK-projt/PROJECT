# Fraude collective · Rapport comparatif

Du 2025-01-02T08:00:00+00:00 au 2025-01-02T13:19:00+00:00, **320 paiements** dont **28 fraudes**. Les deux méthodes déclenchent une alerte pour tout score ≥ 65,00 %.
Version du modèle `demo-logit-1.0`.

Cette expérience contrôlée utilise un modèle de démonstration sur données synthétiques. Il faudra répéter la comparaison sur les scores du membre 3.

## Alertes par transaction

Le graphe fait passer le rappel de **17,86 %** à **42,86 %**. Le nombre de faux positifs passe de **1** à **3**.

| Méthode | VP | FP | VN | FN | Précision | Rappel | F1 | Taux de FP | AP |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Modèle seul | 5 | 1 | 291 | 23 | 83,33 % | 17,86 % | 29,41 % | 0,34 % | 30,70 % |
| Modèle + graphe | 12 | 3 | 289 | 16 | 80,00 % | 42,86 % | 55,81 % | 1,03 % | 53,84 % |

AP mesure la précision moyenne sur la courbe précision-rappel, en regroupant les scores ex æquo. La mention « n.d. » indique un dénominateur nul.

## Groupes signalés

**3 sur 6** groupes confirmés (précision 50,00 %, 3 faux positifs). Ces signalements couvrent **35,71 %** des paiements frauduleux.

**3 sur 4** motifs injectés retrouvés (couverture 75,00 %). Un paiement commun suffit à confirmer un groupe et à retrouver un motif. Cette mesure autorise une détection partielle. Une fraude isolée ne confirme aucun motif collectif.

Le graphe signale **9 des 21 paiements** de ces motifs (42,86 %).

Les groupes incluent les signalements sous le seuil d’alerte. Chaque ligne compte uniquement les paiements déjà signalés lors de leur traitement. Les premiers paiements d’une étoile peuvent ainsi échapper à la détection.

| Groupe | Clients signalés | Paiements | Fraudes | Part de fraude | Motifs |
|---|---:|---:|---:|---:|---|
| `device:D-183` | 3 | 3 | 3 | 100,00 % | `B` |
| `device:D-207` | 4 | 4 | 4 | 100,00 % | `A` |
| `device:D-216` | 2 | 2 | 0 | 0,00 % | — |
| `merchant:M-084` | 1 | 1 | 1 | 100,00 % | — |
| `merchant:M-156` | 2 | 2 | 2 | 100,00 % | `C` |
| `merchant:M-167` | 2 | 2 | 0 | 0,00 % | — |

## Détail des injections

| Motif | Fraudes | Signalées par le graphe | Alertes du modèle | Alertes après enrichissement |
|---|---:|---:|---:|---:|
| `A` | 6 | 4 | 0 | 4 |
| `B` | 5 | 3 | 0 | 3 |
| `C` | 6 | 2 | 0 | 0 |
| `D` | 4 | 0 | 0 | 0 |

## Exemples à examiner

| Cas | Transaction | Groupe | Modèle | Graphe | Score combiné |
|---|---|---|---:|---:|---:|
| Fraude récupérée | `TX-0035` | `device:D-207` | 26,12 % | 90,00 % | 90,00 % |
| Fraude récupérée | `TX-0037` | `device:D-207` | 0,89 % | 90,00 % | 90,00 % |
| Fraude récupérée | `TX-0039` | `device:D-207` | 0,62 % | 90,00 % | 90,00 % |
| Fausse alerte ajoutée | `TX-0205` | `device:D-216` | 5,84 % | 72,00 % | 72,00 % |
| Fausse alerte ajoutée | `TX-0207` | `device:D-216` | 0,76 % | 72,00 % | 72,00 % |
| Fraude manquée | `TX-0010` | — | 36,54 % | 0,00 % | 36,54 % |
| Fraude manquée | `TX-0015` | — | 1,70 % | 0,00 % | 1,70 % |
| Fraude manquée | `TX-0031` | — | 6,48 % | 0,00 % | 6,48 % |
