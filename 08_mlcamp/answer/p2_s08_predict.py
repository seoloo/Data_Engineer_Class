# ==============================================================================
#  파트 2 · STEP 08  예측 API — 모델을 한 번 올려 두고, 요청마다 예측한다
#  C:\mlcamp\answer\p2_s08_predict.py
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


# %% [08-1] serving\app.py 를 카드 사기 탐지 API 로 바꾸십시오(STEP 07 의 내용은 지웁니다). 저장 후 터미널 ② 에 "모델 준비" 가 뜨면, 셀에서 /health 를
#    부르십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print(requests.get(f"{API}/health").json())
# ── 결과 ──
# {'status': 'ok', 'model': 'fraud_rf', 'version': '1', 'threshold': 0.5}
# → {'status': 'ok', 'model': 'fraud_rf', 'version': '1', 'threshold': 0.5}. /health 가 이제 "살아 있다" 에 더해
#   "어떤 모델의 몇 번째 버전으로" 를 말해 줍니다. 서버가 여러 대(파트 5)일 때 어느 서버가 옛 모델을 쓰고 있는지 이 주소로 확인합니다.


# %% [08-2] 시험용 거래 첫 건(samples[0]["tx"])을 /predict 로 보내고 답을 찍으십시오.
r = requests.post(f"{API}/predict", json=samples[0]["tx"])
print(r.status_code, r.json())
# ── 결과 ──
# 200 {'fraud_probability': 0.0001, 'is_fraud': False, 'threshold': 0.5, 'model_version': '1'}
# → 200 · fraud_probability 0.0001 · is_fraud False. 파트 1 STEP 10-8 에서 셀 안에서 구한 확률(소수 셋째 자리까지 0.0)과 같은
#   값을, API 는 넷째 자리까지 돌려줍니다. 이제 이 확률을 파이썬이 아닌 어떤 프로그램도 받을 수 있습니다 — HTTP 와 JSON 만 쓸 줄 알면 됩니다.


# %% [08-3] 시험용 거래 5건을 하나씩 보내 정답 · 확률 · 판정을 나란히 찍으십시오.
for s in samples:
    a = requests.post(f"{API}/predict", json=s["tx"]).json()
    print("정답", s["label"], "→ 확률", a["fraud_probability"], "· 판정", "사기" if a["is_fraud"] else "정상")
# ── 결과 ──
# 정답 0 → 확률 0.0001 · 판정 정상
# 정답 0 → 확률 0.0001 · 판정 정상
# 정답 0 → 확률 0.0011 · 판정 정상
# 정답 1 → 확률 1.0 · 판정 사기
# 정답 1 → 확률 1.0 · 판정 사기
# → 다섯 건 모두 맞습니다. 파트 1 에서 "정답을 거래와 따로 둔" 이유가 여기서 보입니다 — API 에는 거래만 보내고, 돌아온 답을 정답과 맞춰 봅니다.


# %% [08-4] 일부러 틀려 보십시오. Amount 칸을 뺀 거래를 보내 보십시오.
tx = dict(samples[0]["tx"])
tx.pop("Amount")
r = requests.post(f"{API}/predict", json=tx)
print(r.status_code, [(d["loc"], d["msg"]) for d in r.json()["detail"]])
# ── 결과 ──
# 422 [(['body', 'Amount'], 'Field required')]
# → 422 · ['body', 'Amount'] Field required. 파트 1 STEP 10-7 에서 "빠진 값은 만들어 낼 수 없다 — API 가 돌려보내게 만든다" 고 했던
#   것이 이것입니다. 모델까지 가지도 않았습니다.


# %% [08-5] 일부러 틀려 보십시오. Amount 에 "abc" 를 넣어 보내 보십시오. 그리고 "150" 처럼 숫자로 읽을 수 있는 글자도 보내 보십시오.
for val in ["abc", "150"]:
    tx = dict(samples[0]["tx"], Amount=val)
    r = requests.post(f"{API}/predict", json=tx)
    print(repr(val), "→", r.status_code, r.json().get("detail", r.json())[0]["msg"] if r.status_code == 422 else r.json()["fraud_probability"])
# ── 결과 ──
# 'abc' → 422 Input should be a valid number, unable to parse string as a number
# '150' → 200 0.0001
# → "abc" 는 422(실수로 읽을 수 없다), "150" 은 200 — 숫자로 읽을 수 있는 글자는 FastAPI(pydantic)가 바꿔서 받아 줍니다. 너그러운 것이 편하지만,
#   엄격하게 막고 싶으면 strict 모드를 씁니다(부록 C).


# %% [08-6] 기준선을 바꿔 켜 보십시오. 터미널 ② 에서 Ctrl+C 로 uvicorn 을 끄고, FRAUD_THRESHOLD 를 0.0005 로 정한 뒤 다시 켜십시오. 셀에서
#    /health 와 시험용 거래 5건의 판정을 다시 보십시오.
#    ▶ 터미널 ②: $env:FRAUD_THRESHOLD = "0.0005" / .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload
print(requests.get(f"{API}/health").json())
for s in samples:
    a = requests.post(f"{API}/predict", json=s["tx"]).json()
    print("정답", s["label"], "→ 확률", a["fraud_probability"], "· 판정", "사기" if a["is_fraud"] else "정상")
# ── 결과 ──
# {'status': 'ok', 'model': 'fraud_rf', 'version': '1', 'threshold': 0.0005}
# 정답 0 → 확률 0.0001 · 판정 정상
# 정답 0 → 확률 0.0001 · 판정 정상
# 정답 0 → 확률 0.0011 · 판정 사기
# 정답 1 → 확률 1.0 · 판정 사기
# 정답 1 → 확률 1.0 · 판정 사기
# → threshold 0.0005. 확률 0.0011 이던 정상 거래(세 번째)가 이제 사기로 판정됩니다. 코드는 한 줄도 안 바꿨습니다. 기준선을 지나치게 내리면 어떻게 되는지
#   극단으로 보여 준 것입니다 — 파트 1 STEP 08 의 표를 떠올리게 하십시오.


# %% [08-7] 기준선을 원래대로 되돌리십시오. 터미널 ② 에서 Ctrl+C → 환경 변수를 지우고(Remove-Item) → 다시 켠 뒤 /health 로 0.5 인지 확인하십시오.
#    ▶ 터미널 ②: Remove-Item Env:FRAUD_THRESHOLD / .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload
print(requests.get(f"{API}/health").json()["threshold"])
# ── 결과 ──
# 0.5
# → 0.5. 환경 변수는 그 터미널 창 안에서만 살아 있습니다. 터미널을 닫았다 열어도 원래대로 돌아갑니다. 이 STEP 이후의 숫자는 모두 기준선 0.5 입니다.


# %% [08-8] API 의 답이 셀 안의 모델 답과 정말 같은지 확인하십시오. 시험지의 처음 200건을 하나씩 /predict 로 보내 확률을 모으고, MLflow 의 champion 을 셀에서
#    직접 불러 구한 확률과 비교하십시오. 한 건에 몇 ms 걸렸는지도 재십시오.
import time
rows = X_test.head(200).to_dict(orient="records")
t0 = time.time()
api_p = [requests.post(f"{API}/predict", json=r).json()["fraud_probability"] for r in rows]
ms = (time.time() - t0) / len(rows) * 1000
local = mlflow.sklearn.load_model("models:/fraud_rf@champion").predict_proba(X_test.head(200))[:, 1]
print("가장 큰 차이:", round(float(np.max(np.abs(np.array(api_p) - local.round(4)))), 6))
print(f"한 건에 평균 {ms:.1f} ms")
# ── 결과 ──
# 가장 큰 차이: 0.0
# 한 건에 평균 18.1 ms
# → 차이 0 — API 는 소수 넷째 자리로 반올림해 돌려주므로 셀 쪽도 반올림해 비교했습니다. "서빙한 모델이 학습한 모델과 같은 답을 내는가" 는 배포할 때마다 확인해야 하는 첫
#   번째 검사입니다(STEP 10 의 pytest 가 이것을 자동으로). 한 건에 수십 ms — 대부분 요청이 오가는 시간과 나무 50그루를 도는 시간입니다.
