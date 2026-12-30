import unittest

from producteur_qualite import verifier

BONNE = {"transaction_id": "T1", "event_time": "2026-12-01T10:00:00Z", "customer_id": "C1",
         "merchant_id": "M1", "device_id": "D1", "amount": 100.0, "currency": "MAD",
         "country": "MA", "channel": "web"}


class TestQualite(unittest.TestCase):
    def test_transaction_valide(self):
        self.assertIsNone(verifier(BONNE, set()))

    def test_montants_impossibles(self):
        for montant in (-1, 0, "abc", True, None, 2_000_000):
            self.assertIsNotNone(verifier({**BONNE, "amount": montant}, set()), montant)

    def test_champ_manquant(self):
        for champ in BONNE:
            incomplete = {k: v for k, v in BONNE.items() if k != champ}
            self.assertIsNotNone(verifier(incomplete, set()), champ)

    def test_dates(self):
        for date in ("2026-02-30T10:00:00Z", "hier", "2099-01-01T00:00:00Z"):
            self.assertIsNotNone(verifier({**BONNE, "event_time": date}, set()), date)

    def test_doublon(self):
        self.assertEqual(verifier(BONNE, {"T1"}), "doublon")


if __name__ == "__main__":
    unittest.main()
