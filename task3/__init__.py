"""Task 3 — Machine Learning and Fraud Scoring (Membre 3).

Ce package contient la chaîne complète du lot ML :
- contrat de features et transformations partagées ;
- générateur synthétique de données pour les tests locaux ;
- entraînement batch, comparaison de modèles et sélection du seuil ;
- scoring en ligne avec artifact versionné ;
- intégration Spark Structured Streaming via un UDF Python ;
- évaluation et tests de parité batch/online.
"""

from .config import MODEL_VERSION, FEATURE_COLUMNS, LABEL_COLUMN

__all__ = ["MODEL_VERSION", "FEATURE_COLUMNS", "LABEL_COLUMN"]
