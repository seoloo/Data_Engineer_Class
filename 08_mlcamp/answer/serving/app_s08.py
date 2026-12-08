# C:\mlcamp\serving\app.py — STEP 08 카드 사기 예측 API
import os, json
from contextlib import asynccontextmanager

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
import mlflow
import pandas as pd
from fastapi import FastAPI
from pydantic import create_model

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"))
MODEL_NAME = "fraud_rf"
MODEL_ALIAS = os.getenv("MODEL_ALIAS", "champion")
THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.5"))

with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    FEATURES = json.load(f)["features"]                 # 파트 1 송장의 칸 순서 30개

# 받는 모양 — 30칸 모두 실수, 하나라도 빠지면 422
Transaction = create_model("Transaction", **{c: (float, ...) for c in FEATURES})
state = {}                                              # 메모리에 올려 둔 모델


def load_champion():
    mv = mlflow.MlflowClient().get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{mv.version}")
    state.update(model=model, version=mv.version)


@asynccontextmanager
async def lifespan(app):
    load_champion()                                     # 서버가 켜질 때 한 번만
    print(f"모델 준비: {MODEL_NAME} 버전 {state['version']} · 기준선 {THRESHOLD}")
    yield


app = FastAPI(title="카드 사기 탐지 API", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "model": MODEL_NAME, "version": state["version"], "threshold": THRESHOLD}


@app.post("/predict")
def predict(tx: Transaction):
    X = pd.DataFrame([tx.model_dump()])[FEATURES]
    p = float(state["model"].predict_proba(X)[0, 1])
    return {"fraud_probability": round(p, 4), "is_fraud": p >= THRESHOLD,
            "threshold": THRESHOLD, "model_version": state["version"]}
