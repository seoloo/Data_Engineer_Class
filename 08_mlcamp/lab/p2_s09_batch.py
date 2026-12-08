# ==============================================================================
#  파트 2 · STEP 09  여러 건 · 막기 · 남기기 — 운영에 필요한 세 가지
#  C:\mlcamp\lab\p2_s09_batch.py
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


# %% [09-1] serving\app.py 를 여러 건 · 검사 · 기록이 들어간 판으로 바꾸십시오. 저장 후, 시험용 거래 5건을 /predict/batch 로 한 번에 보내 건수 · 사기
#    건수 · 걸린 ms · 확률 목록을 찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)





# %% [09-2] 시험지 처음 1,000건을 한 번에 보내, API 가 사기라고 한 건수와 진짜 사기 건수를 비교하십시오.





# %% [09-3] 같은 200건을 하나씩 200번 보낼 때와, 한 번에 보낼 때 걸린 시간을 비교하십시오.





# %% [09-4] 일부러 틀려 보십시오. 금액이 -5 인 거래를 보내 보십시오.





# %% [09-5] 일부러 틀려 보십시오. 1,001건을 한 번에 보내 보십시오.





# %% [09-6] 예측 기록 logs\predictions.jsonl 을 pandas 로 읽어, 몇 줄인지 · 칸이 몇 개인지 · 마지막 3줄의 시각 · 버전 · 확률 · 금액을 보십시오.
#    (pd.read_json(…, lines=True))





# %% [09-7] 기록으로 운영 요약을 만드십시오. 지금까지 채점한 건수, 사기라고 판정한 비율(확률 0.5 이상), 확률의 평균을 버전별로 보십시오.
