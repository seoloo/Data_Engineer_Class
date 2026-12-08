# C:\mlcamp\tests_wrong\test_wrong.py — STEP 10-7 일부러 틀린 기대
import json
from fastapi.testclient import TestClient
from serving.app import app

with open("data/sample_tx.json", encoding="utf-8") as f:
    SAMPLES = json.load(f)


def test_threshold_is_03():
    with TestClient(app) as c:
        assert c.get("/health").json()["threshold"] == 0.3
