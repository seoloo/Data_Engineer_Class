# ==============================================================================
#  파트 2 · STEP 08  예측 API — 모델을 한 번 올려 두고, 요청마다 예측한다
#  C:\mlcamp\lab\p2_s08_predict.py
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


# %% [08-1] serving\app.py 를 카드 사기 탐지 API 로 바꾸십시오(STEP 07 의 내용은 지웁니다). 저장 후 터미널 ② 에 "모델 준비" 가 뜨면, 셀에서 /health 를
#    부르십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print(requests.get(f"{API}/health").json())




# %% [08-2] 시험용 거래 첫 건(samples[0]["tx"])을 /predict 로 보내고 답을 찍으십시오.
r = requests.post(f"{API}/predict", json=samples[0]["tx"])
print(r.status_code, r.json())




# %% [08-3] 시험용 거래 5건을 하나씩 보내 정답 · 확률 · 판정을 나란히 찍으십시오.
for s in samples:
    a = requests.post(f"{API}/predict", json=s["tx"]).json()
    print("정답", s["label"], "→ 확률", a["fraud_probability"], "· 판정", "사기" if a["is_fraud"] else "정상")




# %% [08-4] 일부러 틀려 보십시오. Amount 칸을 뺀 거래를 보내 보십시오.





# %% [08-5] 일부러 틀려 보십시오. Amount 에 "abc" 를 넣어 보내 보십시오. 그리고 "150" 처럼 숫자로 읽을 수 있는 글자도 보내 보십시오.





# %% [08-6] 기준선을 바꿔 켜 보십시오. 터미널 ② 에서 Ctrl+C 로 uvicorn 을 끄고, FRAUD_THRESHOLD 를 0.0005 로 정한 뒤 다시 켜십시오. 셀에서
#    /health 와 시험용 거래 5건의 판정을 다시 보십시오.
#    ▶ 터미널 ②: $env:FRAUD_THRESHOLD = "0.0005" / .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload





# %% [08-7] 기준선을 원래대로 되돌리십시오. 터미널 ② 에서 Ctrl+C → 환경 변수를 지우고(Remove-Item) → 다시 켠 뒤 /health 로 0.5 인지 확인하십시오.
#    ▶ 터미널 ②: Remove-Item Env:FRAUD_THRESHOLD / .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload





# %% [08-8] API 의 답이 셀 안의 모델 답과 정말 같은지 확인하십시오. 시험지의 처음 200건을 하나씩 /predict 로 보내 확률을 모으고, MLflow 의 champion 을 셀에서
#    직접 불러 구한 확률과 비교하십시오. 한 건에 몇 ms 걸렸는지도 재십시오.
