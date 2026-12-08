# C:\mlcamp\serving\app.py — STEP 12 사기 모델 + 이미지 모델
import os, json, time
from datetime import datetime
from contextlib import asynccontextmanager

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
import mlflow
import pandas as pd
import onnx
import onnxruntime as ort
from fastapi import FastAPI, HTTPException, UploadFile
from PIL import UnidentifiedImageError
from serving import vision
from pydantic import Field, create_model

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"))
MODEL_NAME = "fraud_rf"
MODEL_ALIAS = os.getenv("MODEL_ALIAS", "champion")
THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.5"))
MAX_BATCH = 1000                                        # 한 번에 받는 최대 건수
LOG_PATH = "logs/predictions.jsonl"                     # 파트 3 의 감시가 읽을 기록

with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    FEATURES = json.load(f)["features"]

fields = {c: (float, ...) for c in FEATURES}
fields["Amount"] = (float, Field(ge=0, description="결제 금액 — 0 이상"))
Transaction = create_model("Transaction", **fields)
state = {}


def load_champion():
    mv = mlflow.MlflowClient().get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{mv.version}")
    state.update(model=model, version=mv.version)


def score(rows):
    X = pd.DataFrame(rows)[FEATURES]
    return state["model"].predict_proba(X)[:, 1]


def write_log(rows, probas):
    os.makedirs("logs", exist_ok=True)
    now = datetime.now().isoformat(timespec="seconds")
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        for r, p in zip(rows, probas):
            f.write(json.dumps({"ts": now, "version": state["version"], "proba": round(float(p), 4), **r}) + "\n")


def load_vision():
    proto = mlflow.onnx.load_model("models:/imagenet_resnet18@champion")
    state["vision"] = ort.InferenceSession(proto.SerializeToString())


@asynccontextmanager
async def lifespan(app):
    load_champion()
    load_vision()
    print(f"모델 준비: {MODEL_NAME} 버전 {state['version']} · 기준선 {THRESHOLD}")
    yield


app = FastAPI(title="카드 사기 탐지 API", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "model": MODEL_NAME, "version": state["version"], "threshold": THRESHOLD,
            "vision": "imagenet_resnet18@champion" if "vision" in state else None}


@app.post("/predict")
def predict(tx: Transaction):
    t0 = time.perf_counter()
    row = tx.model_dump()
    p = float(score([row])[0])
    write_log([row], [p])
    return {"fraud_probability": round(p, 4), "is_fraud": p >= THRESHOLD, "threshold": THRESHOLD,
            "model_version": state["version"], "ms": round((time.perf_counter() - t0) * 1000, 1)}


@app.post("/predict/batch")
def predict_batch(txs: list[Transaction]):
    if len(txs) > MAX_BATCH:
        raise HTTPException(status_code=413, detail=f"한 번에 {MAX_BATCH}건까지 받습니다. 받은 건수: {len(txs)}")
    t0 = time.perf_counter()
    rows = [t.model_dump() for t in txs]
    ps = score(rows)
    write_log(rows, ps)
    return {"count": len(rows), "fraud_count": int((ps >= THRESHOLD).sum()), "model_version": state["version"],
            "ms": round((time.perf_counter() - t0) * 1000, 1),
            "results": [{"fraud_probability": round(float(p), 4), "is_fraud": bool(p >= THRESHOLD)} for p in ps]}



@app.post("/reload")
def reload():
    old = state.get("version")
    try:
        load_champion()                                 # 실패하면 state 는 그대로 — 옛 모델로 계속
    except Exception as e:
        raise HTTPException(status_code=503,
                            detail=f"새 모델을 불러오지 못했습니다. 지금 모델(버전 {old})을 계속 씁니다. ({type(e).__name__})")
    return {"old_version": old, "new_version": state["version"]}



@app.post("/predict/image")
async def predict_image(file: UploadFile):
    data = await file.read()
    try:
        img = vision.from_bytes(data)
    except UnidentifiedImageError:
        raise HTTPException(status_code=400, detail=f"이미지 파일이 아닙니다: {file.filename}")
    t0 = time.perf_counter()
    top3 = vision.top_k(state["vision"], vision.preprocess(img), k=3)
    return {"file": file.filename, "top3": top3, "ms": round((time.perf_counter() - t0) * 1000, 1)}
