# ==============================================================================
#  파트 2 · STEP 10  모델 바꿔 끼우기 — 별명 옮기고 /reload · 자동 검사
#  C:\mlcamp\answer\p2_s10_swap.py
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
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# API 주소: http://127.0.0.1:8000 · 시험용 거래 5 건


# %% [10-1] serving\app.py 맨 아래에 /reload 를 더하고 저장하십시오. 셀에서 /health 의 버전과, MLflow 의 champion 이 가리키는 버전을 나란히
#    찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print("API 가 쓰는 버전   :", requests.get(f"{API}/health").json()["version"])
print("champion 이 가리킴 :", client.get_model_version_by_alias("fraud_rf", "champion").version)
# ── 결과 ──
# API 가 쓰는 버전   : 1
# champion 이 가리킴 : 1
# → 둘 다 1. 지금은 맞습니다. 다음 문제에서 이 둘을 어긋나게 해 봅니다.


# %% [10-2] champion 별명을 버전 2 로 옮기십시오. 그리고 /health 의 버전과 champion 이 가리키는 버전을 다시 나란히 찍으십시오.
client.set_registered_model_alias("fraud_rf", "champion", "2")
print("API 가 쓰는 버전   :", requests.get(f"{API}/health").json()["version"])
print("champion 이 가리킴 :", client.get_model_version_by_alias("fraud_rf", "champion").version)
# ── 결과 ──
# API 가 쓰는 버전   : 1
# champion 이 가리킴 : 2
# → API 는 1, champion 은 2 — 어긋났습니다. API 는 켜질 때 불러 둔 모델을 계속 씁니다. 별명만 옮겨서는 서비스가 바뀌지 않습니다. 서버를 다시 켜도 되지만, 그
#   몇 초 동안 들어온 결제는 답을 못 받습니다.


# %% [10-3] /reload 를 POST 로 부르십시오. 그리고 /health 와 시험용 거래 5건의 확률을 다시 보십시오.
print(requests.post(f"{API}/reload").json())
print("API 가 쓰는 버전:", requests.get(f"{API}/health").json()["version"])
for s in samples:
    print("정답", s["label"], "→", requests.post(f"{API}/predict", json=s["tx"]).json()["fraud_probability"])
# ── 결과 ──
# {'old_version': '1', 'new_version': '2'}
# API 가 쓰는 버전: 2
# 정답 0 → 0.0002
# 정답 0 → 0.0003
# 정답 0 → 0.0012
# 정답 1 → 0.9346
# 정답 1 → 0.9762
# → old_version 1 → new_version 2. 서버를 끄지 않고 모델이 바뀌었습니다. 버전 2(100그루 · 깊이 8)는 확률이 조금씩 다릅니다. 이 순간부터
#   logs\predictions.jsonl 에는 version 2 로 적힙니다.


# %% [10-4] 되돌리십시오(롤백). champion 을 다시 버전 1 로 옮기고 /reload 한 뒤 /health 의 버전을 찍으십시오.
client.set_registered_model_alias("fraud_rf", "champion", "1")
print(requests.post(f"{API}/reload").json())
print("API 가 쓰는 버전:", requests.get(f"{API}/health").json()["version"])
# ── 결과 ──
# {'old_version': '2', 'new_version': '1'}
# API 가 쓰는 버전: 1
# → 다시 1. 새 모델이 문제를 일으키면 별명을 되돌리고 /reload — 이것이 롤백입니다. 모델 파일을 다시 찾거나 다시 학습할 필요가 없습니다. 버전 1 은 Registry 에
#   그대로 있기 때문입니다. 단위 프로젝트 평가 기준의 "롤백 · 복구 로직" 이 이것입니다.


# %% [10-5] 일부러 틀려 보십시오. champion 별명을 아예 떼어 낸 뒤 /reload 를 불러 보십시오. 상태 번호와 답, 그리고 /predict 가 여전히 되는지 보십시오. 마지막에
#    별명을 버전 1 에 다시 붙이십시오.
client.delete_registered_model_alias("fraud_rf", "champion")
r = requests.post(f"{API}/reload")
print(r.status_code, r.json())
print("그래도 예측:", requests.post(f"{API}/predict", json=samples[3]["tx"]).json()["fraud_probability"],
      "· 버전", requests.get(f"{API}/health").json()["version"])
client.set_registered_model_alias("fraud_rf", "champion", "1")
print("별명 복구:", client.get_registered_model("fraud_rf").aliases)
# ── 결과 ──
# 503 {'detail': '새 모델을 불러오지 못했습니다. 지금 모델(버전 1)을 계속 씁니다. (RestException)'}
# 그래도 예측: 1.0 · 버전 1
# 별명 복구: {'challenger': '2', 'champion': '1'}
# → 503 Service Unavailable · "지금 모델(버전 1)을 계속 씁니다". 그리고 /predict 는 여전히 답합니다. load_champion 이 성공한 뒤에만
#   state 를 바꾸도록 짠 덕분입니다. 만약 실패한 순간 모델을 비워 버렸다면, 별명 하나 잘못 건드린 것으로 결제 시스템 전체가 멈췄을 것입니다.


# %% [10-6] 자동 검사를 만드십시오. tests\test_api.py 에 검사 네 개(살아 있나 · 시험용 5건의 판정이 정답과 같은가 · Amount 가 빠지면 422 · 음수 금액이면
#    422)를 적고, 터미널 ③ 에서 pytest 로 돌리십시오.
#    ▶ 편집기: tests\test_api.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ③ 에서 칩니다 — 셀이 아닙니다
# .\.venv\Scripts\python.exe -m pytest -q tests
# ── 결과 ──
# ....                                                                     [100%]
# =============================== warnings summary ===============================
# .venv/lib/python3.13/site-packages/fastapi/testclient.py:1
#   C:\mlcamp\.venv/lib/python3.13/site-packages/fastapi/testclient.py:1: StarletteDeprecationWarning: Using `httpx` with `starlette.testclient` is deprecated; install `httpx2` instead.
#     from starlette.testclient import TestClient as TestClient  # noqa
#
# -- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
# 4 passed, 1 warning in 3.40s
# → 4 passed. 주황 warning 1개는 패키지 사이의 "곧 바뀐다" 예고라 무시해도 됩니다. TestClient 는 서버를 따로 켜지 않고 app 을 직접 불러
#   검사합니다(터미널 ② 의 서버와 별개). 점(.) 하나가 검사 하나입니다. 모델 버전을 바꾸거나 app.py 를 고친 뒤 이 한 줄을 돌려 4 passed 가 나오면 내보내도
#   됩니다.


# %% [10-7] 일부러 틀려 보십시오. 기준선이 0.3 이라고 기대하는 틀린 검사(tests_wrong\test_wrong.py)를 만들어 돌려 보십시오.
#    ▶ 편집기: tests_wrong\test_wrong.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ③ 에서 칩니다 — 셀이 아닙니다
# .\.venv\Scripts\python.exe -m pytest -q tests_wrong
# ── 결과 ──
# F                                                                        [100%]
# =================================== FAILURES ===================================
# _____________________________ test_threshold_is_03 _____________________________
#
#     def test_threshold_is_03():
#         with TestClient(app) as c:
# >           assert c.get("/health").json()["threshold"] == 0.3
# E           assert 0.5 == 0.3
#
# tests_wrong/test_wrong.py:12: AssertionError
# ----------------------------- Captured stdout call -----------------------------
# 모델 준비: fraud_rf 버전 1 · 기준선 0.5
# =============================== warnings summary ===============================
# .venv/lib/python3.13/site-packages/fastapi/testclient.py:1
#   C:\mlcamp\.venv/lib/python3.13/site-packages/fastapi/testclient.py:1: StarletteDeprecationWarning: Using `httpx` with `starlette.testclient` is deprecated; install `httpx2` instead.
#     from starlette.testclient import TestClient as TestClient  # noqa
#
# -- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
# =========================== short test summary info ============================
# FAILED tests_wrong/test_wrong.py::test_threshold_is_03 - assert 0.5 == 0.3
# 1 failed, 1 warning in 3.28s
# → 1 failed · assert 0.5 == 0.3. 실패하면 어느 검사의 어느 줄에서 무엇이 달랐는지(왼쪽이 실제, 오른쪽이 기대)를 보여 줍니다. 검사가 틀렸는지 코드가
#   틀렸는지는 사람이 판단합니다 — 이번에는 검사가 틀렸습니다. 확인한 뒤 tests_wrong 폴더는 지워도 됩니다.
