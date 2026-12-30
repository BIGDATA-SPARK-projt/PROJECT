"""Contrat de features et transformations partagées batch / online.

Contrat aligné sur la sortie du Membre 2 (branche HAITAM) :
- `tx_amount_mean_10m`, `tx_amount_std_10m`, `tx_count_10m`,
  `distinct_merchants_10m`, `distinct_devices_10m`, `seconds_since_prev_tx`.
- Fenêtres `(t - 10 min, t]` incluant la transaction courante, strictement
  causales (aucune donnée future).

Règle centrale : les fonctions de ce module ne lisent JAMAIS `is_fraud`.
Le label n'est conservé que pour l'entraînement et l'évaluation.
"""

from __future__ import annotations

import math
from datetime import timezone
from typing import Any, Mapping

import numpy as np
import pandas as pd

from . import config as C


# ---------------------------------------------------------------------------
# Utilitaires de typage / temps
# ---------------------------------------------------------------------------
def _to_float(value: Any, default: float = float("nan")) -> float:
    if value is None:
        return default
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result


def _hour_from_scalar(value: Any) -> int:
    """Heure UTC de l'événement, 0 si absent/invalide."""
    if value is None:
        return 0
    try:
        if isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, bool):
            number = float(value)
            if not math.isfinite(number):
                return 0
            unit = "ms" if abs(number) >= 1e11 else "s"
            timestamp = pd.to_datetime(number, unit=unit, utc=True)
        else:
            timestamp = pd.Timestamp(value)
            if timestamp.tzinfo is None:
                timestamp = timestamp.tz_localize(timezone.utc)
            else:
                timestamp = timestamp.tz_convert(timezone.utc)
        return int(timestamp.hour)
    except Exception:
        return 0


def _hour_series(series: pd.Series) -> pd.Series:
    """Version vectorisée de `_hour_from_scalar`."""
    if series.empty:
        return pd.Series(dtype="int64")
    if pd.api.types.is_numeric_dtype(series):
        numeric = pd.to_numeric(series, errors="coerce")
        median = float(numeric.abs().median()) if numeric.notna().any() else 0.0
        unit = "ms" if median >= 1e11 else "s"
        dates = pd.to_datetime(numeric, unit=unit, utc=True, errors="coerce")
    else:
        dates = pd.to_datetime(series, utc=True, errors="coerce")
    return dates.dt.hour.fillna(0).astype("int64")


def _ensure_columns(frame: pd.DataFrame) -> pd.DataFrame:
    out = frame.copy()
    for column in C.NUMERIC_FEATURES:
        if column not in out.columns:
            out[column] = np.nan
    for column in C.CATEGORICAL_FEATURES:
        if column not in out.columns:
            out[column] = "unknown"
    return out


# ---------------------------------------------------------------------------
# Transformation batch (entraînement / évaluation)
# ---------------------------------------------------------------------------
def prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    """Calcule les features du modèle à partir des champs bruts + fenêtres HAITAM.

    Entrée : DataFrame contenant au minimum `event_time`, `amount`, `channel`,
    `country` et les features de fenêtre du Membre 2 (absentes -> valeurs
    neutres). La colonne `is_fraud` est recopiée si présente, jamais utilisée
    pour calculer une feature.
    """
    if df.empty:
        columns = C.FEATURE_COLUMNS + ([C.LABEL_COLUMN] if C.LABEL_COLUMN in df.columns else [])
        return pd.DataFrame(columns=columns)

    out = _ensure_columns(df)

    amount = pd.to_numeric(out["amount"], errors="coerce").astype(float)
    mean = pd.to_numeric(out["tx_amount_mean_10m"], errors="coerce").astype(float).fillna(0.0)
    std = pd.to_numeric(out["tx_amount_std_10m"], errors="coerce").astype(float).fillna(0.0)
    count = pd.to_numeric(out["tx_count_10m"], errors="coerce").astype(float).fillna(0.0)
    merchants = pd.to_numeric(out["distinct_merchants_10m"], errors="coerce").astype(float).fillna(0.0)
    devices = pd.to_numeric(out["distinct_devices_10m"], errors="coerce").astype(float).fillna(0.0)

    # Première transaction : `seconds_since_prev_tx` est null chez HAITAM ;
    # on l'impute avec une sentinelle neutre (7 jours), comme en online.
    since_prev = (
        pd.to_numeric(out["seconds_since_prev_tx"], errors="coerce")
        .astype(float)
        .fillna(C.NO_PREVIOUS_TXN_SENTINEL_SEC)
        .clip(lower=0.0)
    )

    out["amount_log1p"] = np.log1p(amount.clip(lower=0.0))
    # Anomalie du montant par rapport à la fenêtre 10 min (qui inclut le courant).
    denominator = np.maximum(std.to_numpy(), 1.0)
    deviation = np.where(mean.to_numpy() > 0.0, (amount.to_numpy() - mean.to_numpy()) / denominator, 0.0)
    out["amount_deviation"] = np.nan_to_num(deviation, nan=0.0, posinf=0.0, neginf=0.0)
    out["amount_ratio_to_mean"] = amount.to_numpy() / np.maximum(mean.to_numpy(), 1.0)
    out["txn_time_since_prev_log1p"] = np.log1p(since_prev.to_numpy())
    out["hour_of_day"] = _hour_series(out["event_time"]).to_numpy()
    out["is_night"] = ((out["hour_of_day"] < 6) | (out["hour_of_day"] >= 22)).astype(int)

    # Colonnes brutes utilisées directement par le modèle.
    out["amount"] = amount
    out["tx_amount_mean_10m"] = mean
    out["tx_amount_std_10m"] = std
    out["tx_count_10m"] = count
    out["distinct_merchants_10m"] = merchants
    out["distinct_devices_10m"] = devices
    out["channel"] = out["channel"].fillna("unknown").astype(str)
    out["country"] = out["country"].fillna("unknown").astype(str)

    keep = list(C.FEATURE_COLUMNS)
    if C.LABEL_COLUMN in out.columns:
        keep.append(C.LABEL_COLUMN)
    return out[keep].reset_index(drop=True)


# ---------------------------------------------------------------------------
# Transformation online (une transaction)
# ---------------------------------------------------------------------------
def prepare_online(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Calcule les mêmes features pour un événement unique.

    Les champs `is_fraud` ou tout autre label sont explicitement ignorés.
    Les champs de fenêtre absents prennent des valeurs neutres (0), ce qui
    correspond à un client sans historique dans les 10 dernières minutes.
    """
    amount = _to_float(payload.get("amount"), float("nan"))
    mean = _to_float(payload.get("tx_amount_mean_10m"), 0.0)
    std = _to_float(payload.get("tx_amount_std_10m"), 0.0)
    count = _to_float(payload.get("tx_count_10m"), 0.0)
    merchants = _to_float(payload.get("distinct_merchants_10m"), 0.0)
    devices = _to_float(payload.get("distinct_devices_10m"), 0.0)
    since_prev = _to_float(payload.get("seconds_since_prev_tx"), C.NO_PREVIOUS_TXN_SENTINEL_SEC)

    # Nettoyage des valeurs non finies exactement comme la version batch.
    mean = 0.0 if not math.isfinite(mean) else mean
    std = 0.0 if not math.isfinite(std) else std
    count = 0.0 if not math.isfinite(count) else count
    merchants = 0.0 if not math.isfinite(merchants) else merchants
    devices = 0.0 if not math.isfinite(devices) else devices
    if not math.isfinite(since_prev):
        since_prev = C.NO_PREVIOUS_TXN_SENTINEL_SEC
    since_prev = max(since_prev, 0.0)

    if math.isfinite(amount):
        amount_log1p = math.log1p(max(amount, 0.0))
        deviation = (amount - mean) / max(std, 1.0) if mean > 0.0 else 0.0
        ratio = amount / max(mean, 1.0)
    else:
        amount_log1p = float("nan")
        deviation = 0.0
        ratio = float("nan")

    hour = _hour_from_scalar(payload.get("event_time"))
    channel = payload.get("channel")
    country = payload.get("country")

    return {
        "amount": amount,
        "tx_amount_mean_10m": mean,
        "tx_amount_std_10m": std,
        "tx_count_10m": count,
        "distinct_merchants_10m": merchants,
        "distinct_devices_10m": devices,
        "amount_log1p": amount_log1p,
        "amount_deviation": deviation,
        "amount_ratio_to_mean": ratio,
        "txn_time_since_prev_log1p": math.log1p(since_prev),
        "hour_of_day": hour,
        "is_night": int(hour < 6 or hour >= 22),
        "channel": "unknown" if channel is None or (isinstance(channel, float) and math.isnan(channel)) else str(channel),
        "country": "unknown" if country is None or (isinstance(country, float) and math.isnan(country)) else str(country),
    }


def feature_frame(payload: Mapping[str, Any]) -> pd.DataFrame:
    """DataFrame 1 ligne avec les colonnes dans l'ordre attendu par le modèle."""
    features = prepare_online(payload)
    return pd.DataFrame([[features[column] for column in C.FEATURE_COLUMNS]], columns=C.FEATURE_COLUMNS)
