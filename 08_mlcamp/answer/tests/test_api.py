# C:\mlcamp\tests\test_api.py — STEP 10  (터미널에서: python -m pytest -q tests)
import json
from fastapi.testclient import TestClient
from serving.app import app

with open("data/sample_tx.json", encoding="utf-8") as f:
    SAMPLES = json.load(f)


def test_health():
    with TestClient(app) as c:
        r = c.get("/health")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"


def test_sample_answers():
    with TestClient(app) as c:
        for s in SAMPLES:
            r = c.post("/predict", json=s["tx"])
            assert r.status_code == 200
            assert r.json()["is_fraud"] == bool(s["label"])


def test_missing_amount_is_422():
    with TestClient(app) as c:
        tx = dict(SAMPLES[0]["tx"])
        tx.pop("Amount")
        assert c.post("/predict", json=tx).status_code == 422


def test_negative_amount_is_422():
    with TestClient(app) as c:
        tx = dict(SAMPLES[0]["tx"], Amount=-5)
        assert c.post("/predict", json=tx).status_code == 422
