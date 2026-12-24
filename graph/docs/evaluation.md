# Évaluer la détection collective

La [démonstration](scenario.md) pose deux questions. Le graphe repère-t-il les
réseaux injectés ? Au même seuil, combien de fraudes supplémentaires et de
fausses alertes produit-il ?

## Comparer les mêmes paiements

1. Figer le modèle, les règles et le seuil avant le test. Produire les décisions
   de la période de test sans accéder aux étiquettes.
2. Appeler [`evaluate(rows, labels)`](../fraud_graph/evaluation.py) après le
   calcul des scores. Fournir exactement une étiquette par `transaction_id`,
   avec `is_fraud` booléen ou entier 0/1. Les lots vides, doublons, identifiants
   absents d'un des lots ou décisions incompatibles avec le seuil sont rejetés.
3. Conserver le dictionnaire de mesures et produire le rapport Markdown avec
   `render_report(metrics)`. Les exemples sont les trois premiers cas de chaque
   catégorie, classés par heure UTC puis par identifiant.

Le modèle seul utilise `fraud_score`. La décision enrichie utilise
`combined_score`. Les deux scores sont comparés au même seuil, égalité incluse.
Le score combiné ordonne les priorités d'investigation. Une valeur de 0,90
n'indique pas une probabilité calibrée de 90 %.

| Mesure | Calcul |
| --- | --- |
| Précision | Fraudes alertées / alertes |
| Rappel | Fraudes alertées / fraudes |
| F1 | 2 × VP / (2 × VP + FP + FN) |
| Taux de faux positifs | Paiements légitimes alertés / paiements légitimes |
| Précision moyenne (AP) | Somme des gains de rappel pondérés par la précision à chaque score distinct, par ordre décroissant |

VP et FP comptent les alertes justifiées et injustifiées. FN et VN comptent
les fraudes et les paiements légitimes sans alerte. L'AP regroupe les ex æquo
avant chaque calcul de précision sur la courbe précision-rappel. Un dénominateur
nul donne `null` dans le JSON et « n.d. » dans le rapport.

## Lire les signalements de groupe

Chaque `group_id` distinct compte une fois sur le lot, même si plusieurs
épisodes concernent le même appareil. Seules les opérations portant déjà ce
signal lors du calcul entrent dans le groupe, même sous le seuil d'alerte.
Les premiers clients de l'étoile peuvent donc apparaître dans le graphe sans
être comptés parmi les clients signalés.

Si les motifs sont connus, renseigner `injected_group` avec leur identifiant
ou `null` pour les autres paiements. Dès qu'une ligne fournit le champ, toute
valeur manquante est traitée comme une absence de motif. Un paiement commun
suffit à confirmer un groupe détecté et à retrouver le motif injecté. Ce
critère tolère les correspondances partielles et les coïncidences. Un même
motif retrouvé par deux groupes ne compte qu'une fois en couverture.

| Mesure | Numérateur / dénominateur |
| --- | --- |
| Précision des groupes | Groupes confirmés / groupes signalés |
| Couverture des motifs | Motifs retrouvés / motifs injectés |
| Couverture des paiements injectés | Paiements de motifs signalés / paiements de motifs |
| Couverture des fraudes | Fraudes signalées par le graphe, y compris isolées / toutes les fraudes |
| Part de fraude par groupe | Fraudes dans le groupe / paiements signalés dans ce groupe |

Sans champ `injected_group` dans le lot, une fraude quelconque confirme un
groupe et la couverture des motifs reste inconnue. Cette approximation limite
les comparaisons entre sources.

## Interpréter la démonstration

Avec une fenêtre de 60 minutes et un seuil de 0,65, les motifs A et B apportent
sept fraudes alertées de plus et le terminal partagé D-216 ajoute deux fausses
alertes. Trois motifs sur quatre sont repérés, mais seulement neuf de leurs
21 paiements portent un signal. Les deux opérations signalées du motif C
restent sous le seuil. Le motif D est trop lent pour la fenêtre. Chez M-084,
une fraude isolée coïncide avec un pic de fréquentation et le groupe compte
comme faux positif.

Ce petit échantillon synthétique teste le comportement des règles. Pour
évaluer les scores du membre 3, répéter la comparaison sur une période
ultérieure réservée au test et documenter séparément chaque version du modèle.
