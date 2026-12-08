# C:\mlcamp\serving\app.py — STEP 07 부터 여기에 직접 칩니다
"""
# ------ p2_s07 ------


from fastapi import FastAPI
from pydantic import BaseModel  # 앞으로 class 쓸거임

app = FastAPI(title = "처음 API")

@app.get("/health")
def health():
    return{"status":"ok"}

@app.get("/add")
def add(a: int, b: int):
    return{"a":a, "b":b, "sum":a+b}

@app.get("/hello/{name}")
def hello(name:str, times: int=1):
    return{"message":" ".join([f"안녕,{name}!"]*times)}

class Item(BaseModel):
    name: str
    price : float
    qty : int = 1
    
@app.post("/echo")
def echo(item:Item):
    return{"received":item, "total":item.price * item.qty}
"""
    
# ------ p2_s08 ------
import os, json
from contextlib import asynccontextmanager

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT","1")
import mlflow
import pandas as pd
from fastapi import FastAPI
from pydantic import create_model

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"))
MODEL_NAME = "fraud_rf"
MODEL_ALIAS = os.getenv("MODEL_ALIAS","champion")
THRESHOLD =float(os.getenv("FRAUD_THRESHOLD","0.5"))

with open("models/fraud_rf_meta.json",encoding="utf-8") as f:
    FEATURES = json.load(f)["features"] # 송장에서 칸 30개

# 받는 모양 - 30칸을 모두 실수, 또는 하나라도 빠지면 422 에러 서버 상태
Transaction = create_model("Transaction", **{c: (float, ...) for c in FEATURES})
state = {}

def load_champion():
    mv = mlflow.MlflowClient().get_model_version_by_alias(MODEL_NAME,MODEL_ALIAS)
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{mv.version}")
    state.update(model=model,version=mv.version)

@asynccontextmanager 
async def lifespan(app):            # 서버가 켜졌을때 한번 만 실행하라
    load_champion()
    print(f"모델 준비:{MODEL_NAME} 버전 {state['version']} 기준선 {THRESHOLD}")
    yield

app = FastAPI(title="카드 사기 감지 API",lifespan=lifespan)

@app.get("/health")
def health():
    return{"status":"ok","model":MODEL_NAME,"version":state["version"],"threshold":THRESHOLD}

@app.post("/predict")
def predict(tx:Transaction):
    X = pd.DataFrame([tx.model_dump()])[FEATURES]
    p = float(state["model"].predict_proba(X)[0,1])
    return{"fraud_probability":round(p,4),"is_fraud":p>=THRESHOLD,
           "threshold":THRESHOLD,"model_version":state["version"]}

    
    
    
    
    
    
    
    