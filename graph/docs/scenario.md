# Expérience contrôlée

La fonction [generate](../fraud_graph/scenario.py) crée trois flux reliés par
`transaction_id`. Les transactions synthétiques et les scores alimentent le graphe.
Seul le fichier d’évaluation contient `is_fraud` et `injected_group`. Chaque appel
utilise les mêmes graines locales, 507 pour l’apprentissage et 508 pour le test.

## Modèle de référence

Le 1er janvier 2025 UTC, 1 440 paiements simulés, dont 116 fraudes, servent
à ajuster une régression logistique (`demo-logit-1.0`). Les paiements atypiques
ont un montant médian de 1 700 MAD contre 190 MAD pour les paiements ordinaires.
Les distributions se recouvrent. Environ une fraude d’apprentissage sur cinq
suit le profil ordinaire.

Les trois variables sont `ln(montant / 190)`, le paiement en ligne et le pays
différent de MA. La constante 190 est un paramètre fixé à la génération. La
descente de gradient minimise la perte logistique moyenne en 200 itérations
de pas 0,8 à partir de poids nuls. Les identifiants et les liens entre comptes
sont exclus. Le champ `window_features` reste vide.

Le 2 janvier, de 08 h 00 à 13 h 19 UTC, le modèle figé score 320 paiements,
dont 28 fraudes. Les deux méthodes reçoivent les mêmes scores. Ce modèle
pédagogique permet de mesurer l’effet du graphe avant la livraison des scores
du membre 3. Les résultats sur cet échantillon construit pour tester des motifs
ne prédisent pas les performances sur le flux complet.

## Cas à retrouver

| Cas | Paiements | Comportement attendu avec une fenêtre de 60 min et un seuil de 0,65 |
| --- | ---: | --- |
| A · D-207 et M-184 | 6 | Six clients partagent le même appareil et le même commerçant. Le premier signal arrive sur TX-0035 à 08 h 34. |
| B · D-183 | 5 | Cinq clients paient chez cinq commerçants. L’appareil commun suffit à partir de TX-0100. |
| C · M-156 | 6 | Les appareils diffèrent. Le commerçant attire l’attention à partir de TX-0159 sans déclencher seul une alerte. |
| D · D-189 | 4 | Les paiements espacés de 42 minutes ne réunissent jamais trois clients dans la fenêtre. |
| Terminal D-216 | 4 | Partage légitime. TX-0205 et TX-0207 deviennent des faux positifs. |
| Commerce M-167 | 6 | Une fréquentation légitime produit un signal de groupe. |

Les 7 autres fraudes sont isolées. TX-0280 coïncide avec un pic d’activité
chez M-084. Cette coïncidence ne prouve aucune coordination. La dépense
légitime TX-0271 déclenche déjà le modèle seul et la petite fraude TX-0319
échappe aux deux méthodes. Les premiers paiements d’un groupe conservent
leur décision initiale après découverte du motif.
