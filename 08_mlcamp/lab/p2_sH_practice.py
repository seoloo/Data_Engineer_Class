# ==============================================================================
#  파트 2 · 마무리  혼자 푸는 여덟 문제
#  C:\mlcamp\lab\p2_sH_practice.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
#  문제 아래 빈 줄에 직접 치십시오. 복사·붙여넣기 하지 않습니다.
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


# %% [H-1] (STEP 04) fraud-detection 에서 AP 가 가장 높은 run 의 이름과 AP 를 찾으십시오. 점수가 없는 run 은 빼고.





# %% [H-2] (STEP 05 · 06) 새 도전자를 만드십시오. ExtraTreesClassifier(n_estimators=100, max_depth=12, n_jobs=-1,
#    random_state=42) 를 학습해 run "extratrees-100-12" 에 F1 · AP 와 함께 기록하고 fraud_rf 로 등록하십시오. 등록된 버전 번호를
#    찍으십시오.





# %% [H-3] (STEP 06) champion(버전 1)과 버전 3 을 같은 시험지로 F1 · AP 비교하고, 버전 3 에 challenger 별명을 옮기십시오.





# %% [H-4] (STEP 08 · 10) API 가 지금 어느 버전을 쓰는지 /health 로 확인하고, 시험지의 첫 사기 거래 한 건을 /predict 로 보내 확률을 찍으십시오.





# %% [H-5] (파트 3 예고) 시험지를 첫날(Time < 86,400)과 둘째 날로 나눠 각각 1,000건씩 /predict/batch 로 보내고, API 의 판정과 정답으로 재현율 ·
#    정밀도를 날마다 구하십시오. (한 번에 1,000건까지)





# %% [H-6] (STEP 09) 예측 기록 logs\predictions.jsonl 에서 Time 칸으로 첫날 · 둘째 날을 나눠, 날마다 건수 · 금액 평균 · 확률 평균을 보십시오.





# %% [H-7] (STEP 12) fruits.jpg 를 /predict/image 로 올려 top-3 를 보고, 1 · 2위의 확률 차이를 찍으십시오.





# %% [H-8] (STEP 06 · 11) MLflow 에 등록된 모델 전부를 이름 · 버전 수 · 별명으로 한 줄씩 찍으십시오. 파트 2 를 닫는 정리입니다.
