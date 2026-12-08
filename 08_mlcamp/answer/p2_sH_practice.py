# ==============================================================================
#  파트 2 · 마무리  혼자 푸는 여덟 문제
#  C:\mlcamp\answer\p2_sH_practice.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
#  정답 파일입니다. 먼저 lab 파일에 혼자 써 본 다음에 여십시오.
#  '# ── 결과' 아래 주석은 작성 환경에서 실제로 실행한 출력입니다. (run 번호 · 시각 · ms 는 PC 마다 다릅니다)
# ==============================================================================

# %% [준비] 실행만 하세요 — 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os, json
os.chdir(r"C:\mlcamp")
os.environ["MLFLOW_DISABLE_AGENT_HINT"] = "1"        # mlflow 3.17 이 import 할 때 찍는 안내 문구 끄기
os.environ["MLFLOW_HTTP_REQUEST_MAX_RETRIES"] = "1"  # 서버가 꺼져 있을 때 4분씩 기다리지 않게
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
plt.rcParams["font.family"] = "Malgun Gothic"
plt.rcParams["axes.unicode_minus"] = False
import mlflow
mlflow.set_tracking_uri("http://127.0.0.1:5000")     # 터미널 ① 에서 켠 MLflow 서버
print("MLflow 서버:", mlflow.get_tracking_uri())

from sklearn.model_selection import train_test_split
df = pd.read_csv("data/creditcard.csv")
X = df.drop(columns="Class")
y = df["Class"]
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y)      # 파트 1 과 같은 나누기
print("공부용:", len(X_train), "· 시험용:", len(X_test), "· 시험지 속 사기:", y_test.sum())

import requests
API = "http://127.0.0.1:8000"
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)
print("API 주소:", API, "· 시험용 거래", len(samples), "건")

from mlflow import MlflowClient
client = MlflowClient()
mlflow.set_experiment("fraud-detection")
IMG = "data/images"
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# API 주소: http://127.0.0.1:8000 · 시험용 거래 5 건


# %% [H-1] (STEP 04) fraud-detection 에서 AP 가 가장 높은 run 의 이름과 AP 를 찾으십시오. 점수가 없는 run 은 빼고.
runs = mlflow.search_runs(experiment_names=["fraud-detection"], filter_string="metrics.ap > 0",
                          order_by=["metrics.ap DESC"])
print(runs.iloc[0]["tags.mlflow.runName"], round(runs.iloc[0]["metrics.ap"], 4))
# ── 결과 ──
# final-50-12 0.8695
# → F1 로 줄 세울 때와 1위가 다를 수 있습니다. 무엇으로 줄 세울지(F1 · AP · 시간)는 사람이 정합니다 — 파트 3 의 자동 재학습도 "무엇으로 비교할지" 를 미리 정해
#   두어야 합니다.


# %% [H-2] (STEP 05 · 06) 새 도전자를 만드십시오. ExtraTreesClassifier(n_estimators=100, max_depth=12, n_jobs=-1,
#    random_state=42) 를 학습해 run "extratrees-100-12" 에 F1 · AP 와 함께 기록하고 fraud_rf 로 등록하십시오. 등록된 버전 번호를
#    찍으십시오.
from sklearn.ensemble import ExtraTreesClassifier
from sklearn.metrics import f1_score, average_precision_score
with mlflow.start_run(run_name="extratrees-100-12"):
    et = ExtraTreesClassifier(n_estimators=100, max_depth=12, n_jobs=-1, random_state=42).fit(X_train, y_train)
    p = et.predict_proba(X_test)[:, 1]
    mlflow.log_params({"model": "ExtraTrees", "n_estimators": 100, "max_depth": 12})
    mlflow.log_metrics({"f1": f1_score(y_test, (p >= 0.5).astype(int)), "ap": average_precision_score(y_test, p)})
    info = mlflow.sklearn.log_model(et, name="model", input_example=X_train.head(3),
                                    skops_trusted_types=["sklearn.tree._tree.Tree"], registered_model_name="fraud_rf")
print("버전", info.registered_model_version)
# ── 결과 ──
# 🏃 View run extratrees-100-12 at: http://127.0.0.1:5000/#/experiments/2/runs/381719d3b94a45d287911d771ea85c20
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# 버전 3
# Registered model 'fraud_rf' already exists. Creating a new version of this model...
# Created version '3' of model 'fraud_rf'.
# (경고) Pandas4Warning: Operation with range is deprecated. In a future version these will be treated as scalar-like. To retain the old behavior, explicitly wrap in a Series instead.
# (경고) UserWarning: Hint: Inferred schema contains integer column(s). Integer columns in Python cannot represent missing values. If your input data contains missing values at inference time, it will be encoded as floats and will cause a  …
# → 버전 3. 랜덤 포레스트가 아닌 모델도 같은 이름(fraud_rf) 아래 버전으로 들어갈 수 있습니다. 이름은 "모델 종류" 가 아니라 "이 서비스가 하는 일" 에 붙입니다.
#   ExtraTrees 는 나무가 가지를 자를 자리까지 무작위로 골라 더 빠릅니다.


# %% [H-3] (STEP 06) champion(버전 1)과 버전 3 을 같은 시험지로 F1 · AP 비교하고, 버전 3 에 challenger 별명을 옮기십시오.
for ref in ["fraud_rf@champion", "fraud_rf/3"]:
    m = mlflow.sklearn.load_model(f"models:/{ref}")
    p = m.predict_proba(X_test)[:, 1]
    print(f"{ref:18s} F1 {f1_score(y_test, (p >= 0.5).astype(int)):.4f} · AP {average_precision_score(y_test, p):.4f}")
client.set_registered_model_alias("fraud_rf", "challenger", "3")
print(client.get_registered_model("fraud_rf").aliases)
# ── 결과 ──
# fraud_rf@champion  F1 0.8757 · AP 0.8695
# fraud_rf/3         F1 0.8024 · AP 0.8572
# {'challenger': '3', 'champion': '1'}
# → challenger 가 2 에서 3 으로 옮겨 갔습니다. champion 을 옮길지는 숫자를 보고 사람이 정합니다 — 이 결과라면 그대로 둡니다.


# %% [H-4] (STEP 08 · 10) API 가 지금 어느 버전을 쓰는지 /health 로 확인하고, 시험지의 첫 사기 거래 한 건을 /predict 로 보내 확률을 찍으십시오.
print("API 버전:", requests.get(f"{API}/health").json()["version"])
tx = X_test[y_test == 1].iloc[0].to_dict()
print(requests.post(f"{API}/predict", json=tx).json())
# ── 결과 ──
# API 버전: 1
# {'fraud_probability': 1.0, 'is_fraud': True, 'threshold': 0.5, 'model_version': '1', 'ms': 16.0}
# → 버전 1 그대로입니다. H-3 에서 challenger 만 옮겼고 champion 은 건드리지 않았기 때문입니다. 별명 옮기기와 /reload 사이에 "사람의 판단" 이
#   들어갑니다.


# %% [H-5] (파트 3 예고) 시험지를 첫날(Time < 86,400)과 둘째 날로 나눠 각각 1,000건씩 /predict/batch 로 보내고, API 의 판정과 정답으로 재현율 ·
#    정밀도를 날마다 구하십시오. (한 번에 1,000건까지)
from sklearn.metrics import recall_score, precision_score
for name, mask in [("첫날", X_test["Time"] < 86400), ("둘째 날", X_test["Time"] >= 86400)]:
    Xd, yd = X_test[mask], y_test[mask]
    Xd = pd.concat([Xd[yd == 1], Xd[yd == 0].head(1000 - int(yd.sum()))])       # 사기 전부 + 정상으로 1,000건
    yd = yd.loc[Xd.index]
    a = requests.post(f"{API}/predict/batch", json=Xd.to_dict(orient="records")).json()
    pred = [int(r["is_fraud"]) for r in a["results"]]
    print(name, "사기", int(yd.sum()), "건 · 재현율", round(recall_score(yd, pred), 4), "· 정밀도", round(precision_score(yd, pred), 4))
# ── 결과 ──
# 첫날 사기 65 건 · 재현율 0.8308 · 정밀도 1.0
# 둘째 날 사기 33 건 · 재현율 0.8182 · 정밀도 0.9643
# → 날에 따라 성적이 다릅니다(파트 1 마무리 H-7 과 같은 이야기를 이번에는 API 로). 서비스 중에는 정답이 며칠 뒤에야 오므로, 정답 없이도 "요즘 들어오는 거래가 달라졌다"
#   를 알아채는 법이 필요합니다 — 파트 3 의 Evidently.


# %% [H-6] (STEP 09) 예측 기록 logs\predictions.jsonl 에서 Time 칸으로 첫날 · 둘째 날을 나눠, 날마다 건수 · 금액 평균 · 확률 평균을 보십시오.
log = pd.read_json("logs/predictions.jsonl", lines=True)
log["day"] = np.where(log["Time"] < 86400, "첫날", "둘째 날")
log.groupby("day").agg(건수=("proba", "size"), 금액평균=("Amount", "mean"), 확률평균=("proba", "mean")).round(3)
# ── 결과 ──
#         건수     금액평균   확률평균
# day                       
# 둘째 날  1692   76.904  0.016
# 첫날    1730  100.996  0.035
# → 정답 칸이 없어도 기록만으로 "들어온 데이터의 모습" 을 날마다 비교할 수 있습니다. 파트 3 은 이 비교를 30칸 모두에 대해, 통계 검정으로, 날마다 자동으로 합니다.


# %% [H-7] (STEP 12) fruits.jpg 를 /predict/image 로 올려 top-3 를 보고, 1 · 2위의 확률 차이를 찍으십시오.
with open(f"{IMG}/fruits.jpg", "rb") as f:
    a = requests.post(f"{API}/predict/image", files={"file": ("fruits.jpg", f, "image/jpeg")}).json()
for t in a["top3"]:
    print(round(t["prob"], 3), t["label"])
print("1 · 2위 차이:", round(a["top3"][0]["prob"] - a["top3"][1]["prob"], 3))
# ── 결과 ──
# 0.57 lemon
# 0.418 orange
# 0.003 fig
# 1 · 2위 차이: 0.152
# → lemon 과 orange 가 박빙입니다. 1 · 2위가 비슷하면 모델이 "헷갈린다" 는 뜻입니다. 이런 사진을 따로 모아 사람에게 다시 보이는 것이 CV 서비스 운영의 흔한
#   방법입니다(파트 3 · 최종 프로젝트 2팀).


# %% [H-8] (STEP 06 · 11) MLflow 에 등록된 모델 전부를 이름 · 버전 수 · 별명으로 한 줄씩 찍으십시오. 파트 2 를 닫는 정리입니다.
for rm in client.search_registered_models():
    n = len(client.search_model_versions(f"name='{rm.name}'"))
    print(f"{rm.name:18s} 버전 {n}개 · 별명 {rm.aliases}")
# ── 결과 ──
# fraud_rf           버전 3개 · 별명 {'challenger': '3', 'champion': '1'}
# imagenet_resnet18  버전 1개 · 별명 {'champion': '1'}
# → fraud_rf 버전 3개 · champion 1 · challenger 3, imagenet_resnet18 버전 1개 · champion 1. 파트 3 의 Airflow 는 이
#   진열장에 버전 4, 5 … 를 자동으로 올리고, 이기면 champion 을 옮긴 뒤 /reload 를 부르게 됩니다.
