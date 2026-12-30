"""Configuration et contrat de features du lot 3 (ML / scoring)."""

from pathlib import Path

# ---------------------------------------------------------------------------
# Versionning
# ---------------------------------------------------------------------------
MODEL_VERSION = "fraud_v1.0.0"
FEATURE_VERSION = "features_v1"

# ---------------------------------------------------------------------------
# Noms de colonnes du contrat d'événement
# ---------------------------------------------------------------------------
TRANSACTION_ID = "transaction_id"
EVENT_TIME = "event_time"
CUSTOMER_ID = "customer_id"
MERCHANT_ID = "merchant_id"
DEVICE_ID = "device_id"
AMOUNT = "amount"
CURRENCY = "currency"
COUNTRY = "country"
CHANNEL = "channel"

# Label : utilisé UNIQUEMENT pour l'entraînement et l'évaluation.
LABEL_COLUMN = "is_fraud"

# ---------------------------------------------------------------------------
# Features d'entrée du modèle
# ---------------------------------------------------------------------------
# Features produites par le job Spark Structured Streaming du Membre 2.
# Fenêtres glissantes de 10 minutes calculées sur les transactions STRICTEMENT
# antérieures à l'événement courant (fenêtre [t - 10 min, t[ ).
UPSTREAM_WINDOW_FEATURES = [
    "amount_mean_10m",
    "amount_std_10m",
    "txn_count_10m",
    "merchant_count_10m",
    "device_count_10m",
    "time_since_prev_txn_sec",
]

# Features dérivées calculées par le lot 3, de façon identique en batch et online.
DERIVED_NUMERIC_FEATURES = [
    "amount_log1p",
    "amount_deviation",
    "amount_ratio_to_mean",
    "txn_time_since_prev_log1p",
    "hour_of_day",
    "is_night",
]

NUMERIC_FEATURES = [
    "amount",
    "amount_mean_10m",
    "amount_std_10m",
    "txn_count_10m",
    "merchant_count_10m",
    "device_count_10m",
    "amount_log1p",
    "amount_deviation",
    "amount_ratio_to_mean",
    "txn_time_since_prev_log1p",
    "hour_of_day",
    "is_night",
]

CATEGORICAL_FEATURES = ["channel", "country"]

# Variables vues par le préprocesseur (imputation + encodage + normalisation).
FEATURE_COLUMNS = NUMERIC_FEATURES + CATEGORICAL_FEATURES

# Colonnes jamais autorisées en inférence.
FORBIDDEN_INFERENCE_COLUMNS = [LABEL_COLUMN]

# Champs minimaux acceptés par le scorer en ligne.
# Les champs de fenêtre absents sont remplacés par des valeurs par défaut
# neutres définies dans features.prepare_online().
ONLINE_REQUIRED_INPUT_FIELDS = [
    TRANSACTION_ID,
    EVENT_TIME,
    CUSTOMER_ID,
    AMOUNT,
    CHANNEL,
    COUNTRY,
]

CHANNEL_VALUES = ["web", "pos", "mobile"]
COUNTRY_VALUES = ["FR", "US", "GB", "DE", "ES", "TN", "DZ", "MA"]

# ---------------------------------------------------------------------------
# Seuil et niveaux de risque
# ---------------------------------------------------------------------------
# Le seuil d'alerte est sélectionné sur le jeu de validation (maximisation du
# F1) puis stocké dans l'artifact. Ces valeurs ne servent que de secours.
DEFAULT_ALERT_THRESHOLD = 0.50
MEDIUM_RISK_RATIO = 0.60  # medium si score >= 0.60 * seuil d'alerte

# ---------------------------------------------------------------------------
# Chemins
# ---------------------------------------------------------------------------
PACKAGE_DIR = Path(__file__).resolve().parent
PROJECT_DIR = PACKAGE_DIR.parent
DEFAULT_ARTIFACTS_DIR = PACKAGE_DIR / "artifacts"
MODEL_ARTIFACT_FILENAME = "fraud_model.joblib"
METADATA_FILENAME = "metadata.json"
METRICS_FILENAME = "metrics.json"
REPORT_FILENAME = "report.md"

# ---------------------------------------------------------------------------
# Données synthétiques locales (remplaçables par le générateur de l'équipe)
# ---------------------------------------------------------------------------
DEFAULT_SYNTHETIC_ROWS = 6000
DEFAULT_FRAUD_RATE = 0.04
RANDOM_SEED = 42
WINDOW_MINUTES = 10
NO_PREVIOUS_TXN_SENTINEL_SEC = 7 * 24 * 3600.0
