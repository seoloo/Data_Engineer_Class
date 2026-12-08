# ==============================================================================
#  파트 2 · STEP 10  모델 바꿔 끼우기 — 별명 옮기고 /reload · 자동 검사
#  C:\mlcamp\lab\p2_s10_swap.py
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


# %% [10-1] serving\app.py 맨 아래에 /reload 를 더하고 저장하십시오. 셀에서 /health 의 버전과, MLflow 의 champion 이 가리키는 버전을 나란히
#    찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)





# %% [10-2] champion 별명을 버전 2 로 옮기십시오. 그리고 /health 의 버전과 champion 이 가리키는 버전을 다시 나란히 찍으십시오.





# %% [10-3] /reload 를 POST 로 부르십시오. 그리고 /health 와 시험용 거래 5건의 확률을 다시 보십시오.





# %% [10-4] 되돌리십시오(롤백). champion 을 다시 버전 1 로 옮기고 /reload 한 뒤 /health 의 버전을 찍으십시오.





# %% [10-5] 일부러 틀려 보십시오. champion 별명을 아예 떼어 낸 뒤 /reload 를 불러 보십시오. 상태 번호와 답, 그리고 /predict 가 여전히 되는지 보십시오. 마지막에
#    별명을 버전 1 에 다시 붙이십시오.





# %% [10-6] 자동 검사를 만드십시오. tests\test_api.py 에 검사 네 개(살아 있나 · 시험용 5건의 판정이 정답과 같은가 · Amount 가 빠지면 422 · 음수 금액이면
#    422)를 적고, 터미널 ③ 에서 pytest 로 돌리십시오.
#    ▶ 편집기: tests\test_api.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ③ 에서 칩니다 — 셀이 아닙니다





# %% [10-7] 일부러 틀려 보십시오. 기준선이 0.3 이라고 기대하는 틀린 검사(tests_wrong\test_wrong.py)를 만들어 돌려 보십시오.
#    ▶ 편집기: tests_wrong\test_wrong.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ③ 에서 칩니다 — 셀이 아닙니다
