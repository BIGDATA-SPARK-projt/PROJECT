"""Explainable investigation signals. No target or future transaction as input."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Rules:
    lookback_minutes: int = 60
    device_min: int = 3
    merchant_min: int = 5
    threshold: float = 0.65

    def __post_init__(self):
        if self.lookback_minutes < 1 or min(self.device_min, self.merchant_min) < 2:
            raise ValueError("Fenêtre positive et au moins deux clients par groupe")
        if not 0 < self.threshold <= 1:
            raise ValueError("Le seuil doit appartenir à ]0, 1]")


def enrich(payment: dict, score: dict, counts: dict, rules: Rules) -> dict:
    device = counts["device_customers"]
    merchant = counts["merchant_customers"]
    pair = counts["pair_customers"]
    risk, kind, reasons = 0.0, None, []
    if merchant >= rules.merchant_min:
        risk, kind = 0.40, "merchant"
        reasons.append(f"Commerçant fréquenté par {merchant} clients distincts")
    if device >= rules.device_min:
        risk, kind = 0.72, "device"
        reasons.append(f"Appareil partagé par {device} clients distincts")
        if pair >= rules.device_min:
            risk = 0.90
            reasons.append(f"Même appareil chez le même commerçant pour {pair} clients")

    baseline = score["fraud_score"]
    if baseline >= rules.threshold:
        reasons.append("Seuil du modèle tabulaire atteint")
    combined = max(baseline, risk)
    alert = combined >= rules.threshold
    return {
        **payment, **score, **counts,
        "graph_version": "1.0", "lookback_minutes": rules.lookback_minutes,
        "graph_risk": risk, "combined_score": combined,
        "group_id": f"{kind}:{payment[kind + '_id']}" if kind else None,
        "group_type": kind, "reasons": reasons,
        "risk_level": "HIGH" if alert else ("REVIEW" if kind else "LOW"),
        "threshold": rules.threshold, "alert": alert,
        "alert_id": f"graph-v1:{payment['transaction_id']}" if alert else None,
    }
