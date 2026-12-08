# ==============================================================================
#  파트 2 · STEP 09  여러 건 · 막기 · 남기기 — 운영에 필요한 세 가지
#  C:\mlcamp\answer\p2_s09_batch.py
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
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# API 주소: http://127.0.0.1:8000 · 시험용 거래 5 건


# %% [09-1] serving\app.py 를 여러 건 · 검사 · 기록이 들어간 판으로 바꾸십시오. 저장 후, 시험용 거래 5건을 /predict/batch 로 한 번에 보내 건수 · 사기
#    건수 · 걸린 ms · 확률 목록을 찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
r = requests.post(f"{API}/predict/batch", json=[s["tx"] for s in samples])
a = r.json()
print(r.status_code, "건수", a["count"], "· 사기", a["fraud_count"], "· 버전", a["model_version"], "·", a["ms"], "ms")
print([x["fraud_probability"] for x in a["results"]])
# ── 결과 ──
# 200 건수 5 · 사기 2 · 버전 1 · 52.0 ms
# [0.0001, 0.0001, 0.0011, 1.0, 1.0]
# → 본문이 사전 하나가 아니라 사전의 목록 입니다. 답의 results 순서는 보낸 순서와 같습니다. 이 요청으로 logs\predictions.jsonl 에 다섯 줄이 생겼습니다.


# %% [09-2] 시험지 처음 1,000건을 한 번에 보내, API 가 사기라고 한 건수와 진짜 사기 건수를 비교하십시오.
rows = X_test.head(1000).to_dict(orient="records")
a = requests.post(f"{API}/predict/batch", json=rows).json()
print("API 가 사기라고 한 건:", a["fraud_count"], "· 진짜 사기:", int(y_test.head(1000).sum()), "·", a["ms"], "ms")
# ── 결과 ──
# API 가 사기라고 한 건: 2 · 진짜 사기: 1 · 49.3 ms
# → 1,000건을 한 번에 채점하는 데 수십 ms. API 는 2건, 진짜 사기는 1건 — 적어도 1건은 괜히 막은 것입니다. 어느 거래를 맞히고 틀렸는지는 results 를
#   y_test 와 짝지어야 압니다(마무리 H-5).


# %% [09-3] 같은 200건을 하나씩 200번 보낼 때와, 한 번에 보낼 때 걸린 시간을 비교하십시오.
import time
rows = X_test.head(200).to_dict(orient="records")
t0 = time.time()
for r in rows:
    requests.post(f"{API}/predict", json=r)
one_by_one = time.time() - t0
t0 = time.time()
requests.post(f"{API}/predict/batch", json=rows)
batch = time.time() - t0
print(f"하나씩 200번: {one_by_one:.2f}초 · 한 번에: {batch:.2f}초 · {one_by_one / batch:.0f}배")
# ── 결과 ──
# 하나씩 200번: 4.32초 · 한 번에: 0.03초 · 160배
# → 수십 배 차이. 한 건씩 보낼 때는 요청이 오가는 시간과 표를 만드는 시간이 200번 반복됩니다. 결제 순간의 판정은 한 건씩(/predict), 밤에 하루치를 다시 채점하는 일은
#   한 번에(/predict/batch) — 쓰임새에 따라 주소를 나눕니다.


# %% [09-4] 일부러 틀려 보십시오. 금액이 -5 인 거래를 보내 보십시오.
tx = dict(samples[0]["tx"], Amount=-5)
r = requests.post(f"{API}/predict", json=tx)
print(r.status_code, [(d["loc"], d["msg"]) for d in r.json()["detail"]])
# ── 결과 ──
# 422 [(['body', 'Amount'], 'Input should be greater than or equal to 0')]
# → 422 · Input should be greater than or equal to 0. Field(ge=0) 한 줄로 막았습니다. 모델은 음수 금액을 본 적이 없어서, 넣으면
#   오류 없이 엉뚱한 확률을 냅니다(파트 1 STEP 06-5 의 조용한 함정). 문 앞에서 막는 것이 가장 쌉니다.


# %% [09-5] 일부러 틀려 보십시오. 1,001건을 한 번에 보내 보십시오.
rows = X_test.head(1001).to_dict(orient="records")
r = requests.post(f"{API}/predict/batch", json=rows)
print(r.status_code, r.json())
# ── 결과 ──
# 413 {'detail': '한 번에 1000건까지 받습니다. 받은 건수: 1001'}
# → 413 Content Too Large · detail 에 우리가 적은 한국어 문장. HTTPException 으로 상태 번호와 설명을 직접 정할 수 있습니다. 422 는 "모양이
#   틀렸다", 413 은 "너무 크다" — 번호만 보고도 보낸 쪽이 무엇을 고칠지 압니다.


# %% [09-6] 예측 기록 logs\predictions.jsonl 을 pandas 로 읽어, 몇 줄인지 · 칸이 몇 개인지 · 마지막 3줄의 시각 · 버전 · 확률 · 금액을 보십시오.
#    (pd.read_json(…, lines=True))
import pandas as pd
log = pd.read_json("logs/predictions.jsonl", lines=True)
print(len(log), "줄 ·", log.shape[1], "칸")
log[["ts", "version", "proba", "Amount"]].tail(3)
# ── 결과 ──
# 1405 줄 · 33 칸
#                        ts  version   proba  Amount
# 1402  2026-10-30T14:30:25        1  0.0001   74.26
# 1403  2026-10-30T14:30:25        1  0.0002    1.00
# 1404  2026-10-30T14:30:25        1  0.0001   57.68
# → 09-1 ~ 09-3 에서 보낸 것이 전부 남았습니다(처음이면 1,405줄 — 5 + 1,000 + 200 + 200). 422 · 413 으로 돌려보낸 요청은 모델까지 가지
#   않았으므로 기록되지 않습니다. 칸 33개 = 시각 · 버전 · 확률 + 거래 30칸. 파트 3 에서 이 표를 학습 데이터와 나란히 놓고 "달라졌나" 를 봅니다.


# %% [09-7] 기록으로 운영 요약을 만드십시오. 지금까지 채점한 건수, 사기라고 판정한 비율(확률 0.5 이상), 확률의 평균을 버전별로 보십시오.
log.assign(사기판정=log["proba"] >= 0.5).groupby("version").agg(
    건수=("proba", "size"), 사기판정_비율=("사기판정", "mean"), 평균확률=("proba", "mean")).round(4)
# ── 결과 ──
#            건수  사기판정_비율    평균확률
# version                       
# 1        1405   0.0043  0.0038
# → 지금은 버전 1 하나뿐입니다. STEP 10 에서 버전을 바꿔 끼우면 줄이 둘로 늘어납니다. 사기 판정 비율이 갑자기 두 배가 되는 날이 오면 — 사기가 늘었거나, 들어오는
#   데이터가 바뀌었거나, 모델이 망가진 것입니다. 파트 3 의 대시보드가 이 숫자를 날마다 그립니다.
