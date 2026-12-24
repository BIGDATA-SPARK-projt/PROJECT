# PROJECT

## Membre 5 · Mohammed · Détection de fraude collective

Le [module graphe](graph/README.md) relie les clients, appareils et commerçants
dans Neo4j. Il enrichit les scores du modèle, explique les alertes et les publie
sur Kafka à la demande.

Sur **320 paiements synthétiques**, le rappel passe de 17,86 % à 42,86 %,
avec deux fausses alertes supplémentaires. La démonstration utilise un modèle
de référence entraîné sur une journée antérieure.

- [Installation, démonstration et intégration](graph/README.md)
- [Rapport comparatif et exemples d'erreurs](graph/examples/report.md)
- [Tableau de bord autonome](graph/examples/dashboard.html) à télécharger puis ouvrir dans un navigateur
- [Modèle de données et règles](graph/docs/graph.md)
