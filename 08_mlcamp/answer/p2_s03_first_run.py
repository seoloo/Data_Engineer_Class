# ==============================================================================
#  파트 2 · STEP 03  첫 기록 — 실험 묶음 · run · 설정 · 점수
#  C:\mlcamp\answer\p2_s03_first_run.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다.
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

import joblib
model = joblib.load("models/fraud_rf.joblib")            # 파트 1 STEP 10 의 모델 (나무 50그루)
with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    meta = json.load(f)
print("파트 1 모델:", meta["params"], meta["metrics"])
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# 파트 1 모델: {'n_estimators': 50, 'max_depth': 12} {'recall': 0.8265, 'precision': 0.931, 'f1': 0.8757, 'ap': 0.8695}


# %% [03-1] 연습용 실험 묶음 p2-first-steps 를 만들고(이미 있으면 그것을 고름), 번호와 이름을 찍으십시오.
exp = mlflow.set_experiment("p2-first-steps")
print(exp.experiment_id, exp.name)
# ── 결과 ──
# 1 p2-first-steps
# → set_experiment 는 "없으면 만들고, 있으면 고른다" 입니다. 이 셀을 몇 번 실행해도 묶음은 하나입니다. 브라우저를 새로 고치면 왼쪽 Experiments 에
#   p2-first-steps 가 생깁니다.


# %% [03-2] run 하나를 열어 n_estimators=50 을 설정으로, f1=0.8757 을 점수로 적고, run 번호를 찍으십시오. run 이름은 "첫 기록".
with mlflow.start_run(run_name="첫 기록") as run:
    mlflow.log_param("n_estimators", 50)
    mlflow.log_metric("f1", 0.8757)
print("run_id:", run.info.run_id)
# ── 결과 ──
# 🏃 View run 첫 기록 at: http://127.0.0.1:5000/#/experiments/1/runs/2140055701784197a234f5c73573212a
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# run_id: 2140055701784197a234f5c73573212a
# → with 블록이 끝날 때 🏃 View run … 주소가 찍힙니다. Ctrl 을 누른 채 그 주소를 클릭하면 브라우저에서 그 run 이 열립니다. run_id 는 32글자 고유
#   번호라 PC 마다 다릅니다.


# %% [03-3] 파트 1 의 송장(meta)에 있는 설정과 점수를 log_params · log_metrics 로 한꺼번에 적으십시오. run 이름은 "파트1 최종 모델".
with mlflow.start_run(run_name="파트1 최종 모델") as run:
    mlflow.log_params(meta["params"])
    mlflow.log_param("threshold", meta["threshold"])
    mlflow.log_metrics(meta["metrics"])
print(run.info.run_name, "→ 설정", len(meta["params"]) + 1, "개 · 점수", len(meta["metrics"]), "개")
# ── 결과 ──
# 🏃 View run 파트1 최종 모델 at: http://127.0.0.1:5000/#/experiments/1/runs/cddfdbfe8c4b44b3b3ed9e5f11486177
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# 파트1 최종 모델 → 설정 3 개 · 점수 4 개
# → 사전 하나로 여러 개를 적습니다. 파트 1 에서 손으로 만든 송장이 그대로 MLflow 의 한 줄이 됐습니다.


# %% [03-4] 같은 run 에 꼬리표 세 개를 붙이십시오 — 만든 사람(author), 데이터(data), 단계(stage). 이미 닫힌 run 은 run_id 로 다시 열어 이어 적습니다.
with mlflow.start_run(run_id=run.info.run_id):
    mlflow.set_tags({"author": "홍길동", "data": "creditcard.csv", "stage": "part1"})
print(mlflow.get_run(run.info.run_id).data.tags["author"])
# ── 결과 ──
# 🏃 View run 파트1 최종 모델 at: http://127.0.0.1:5000/#/experiments/1/runs/cddfdbfe8c4b44b3b3ed9e5f11486177
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# 홍길동
# → start_run(run_id=…) 은 "닫힌 run 을 다시 열어 이어 적기" 입니다. 학습은 오늘 하고 그림은 내일 붙이는 일이 실무에서 흔합니다(STEP 05 에서 다시
#   씁니다). 꼬리표에는 mlflow. 으로 시작하는 것이 자동으로 몇 개 더 붙어 있습니다(실행한 파일 · 사용자 등).


# %% [03-5] 이 실험 묶음의 run 들을 표(DataFrame)로 꺼내, 이름 · 상태 · 설정 n_estimators · 점수 f1 칸만 보십시오. (mlflow.search_runs)
runs = mlflow.search_runs(experiment_names=["p2-first-steps"])
runs[["tags.mlflow.runName", "status", "params.n_estimators", "metrics.f1"]]
# ── 결과 ──
#   tags.mlflow.runName    status params.n_estimators  metrics.f1
# 0           파트1 최종 모델  FINISHED                  50      0.8757
# 1                첫 기록  FINISHED                  50      0.8757
# → search_runs 는 pandas 표를 돌려줍니다. 칸 이름이 params. · metrics. · tags. 로 시작합니다. 설정은 언제나 글자("50")로, 점수는 숫자로
#   저장됩니다 — 설정으로 걸러 낼 때 따옴표가 필요한 이유입니다(STEP 04-5).


# %% [03-6] 파트 1 모델(나무 50그루)에서 앞의 나무 k 그루만 써서 사기 확률을 내면 F1 이 어떻게 변하는지, k = 1, 5, 10, 20, 30, 40, 50 마다 step 을
#    붙여 같은 이름(f1_by_trees)으로 적으십시오.
from sklearn.metrics import f1_score
with mlflow.start_run(run_name="나무 수에 따른 F1"):
    for k in [1, 5, 10, 20, 30, 40, 50]:
        proba = np.mean([t.predict_proba(X_test.values)[:, 1] for t in model.estimators_[:k]], axis=0)
        f1 = f1_score(y_test, (proba >= 0.5).astype(int))
        mlflow.log_metric("f1_by_trees", f1, step=k)
        print(k, "그루 → F1", round(f1, 4))
# ── 결과 ──
# 1 그루 → F1 0.6979
# 5 그루 → F1 0.8462
# 10 그루 → F1 0.871
# 20 그루 → F1 0.8587
# 30 그루 → F1 0.8696
# 40 그루 → F1 0.8757
# 50 그루 → F1 0.8757
# 🏃 View run 나무 수에 따른 F1 at: http://127.0.0.1:5000/#/experiments/1/runs/fb2f2ffd44ca414c907af3847ed63380
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# → 랜덤 포레스트의 확률은 나무들의 확률 평균이라 이렇게 나눠 볼 수 있습니다. 브라우저에서 이 run → Model metrics 탭을 열면 f1_by_trees 가 꺾은선으로
#   그려져 있습니다. 학습 중간중간의 점수(딥러닝의 에포크마다 손실 등)를 이렇게 적습니다. X_test.values 로 넣은 것은 나무 하나하나가 칸 이름 없이 학습됐기 때문입니다.


# %% [03-7] 일부러 틀려 보십시오. run 하나에서 n_estimators 를 50 으로 적은 뒤 100 으로 다시 적어 보십시오.
with mlflow.start_run(run_name="설정 두 번") as r:
    mlflow.log_param("n_estimators", 50)
    try:
        mlflow.log_param("n_estimators", 100)
    except Exception as e:
        print(type(e).__name__, ":", str(e).splitlines()[0][:160])
# ── 결과 ──
# MlflowException : INVALID_PARAMETER_VALUE: Changing param values is not allowed. Param with key='n_estimators' was already logged with value='50' for run ID='46f0db57de8e47a9ba54
# 🏃 View run 설정 두 번 at: http://127.0.0.1:5000/#/experiments/1/runs/46f0db57de8e47a9ba5457a520ec7832
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# → MlflowException — Changing param values is not allowed. 설정은 "이 run 은 이 조건으로 했다" 는 기록이라 고칠 수 없습니다.
#   설정을 바꿔 다시 하고 싶으면 새 run 을 엽니다. 점수(metric)는 step 을 붙여 여러 번 적을 수 있다는 점과 다릅니다.


# %% [03-8] 일부러 틀려 보십시오. run 안에서 오류(1 / 0)가 나면 그 run 이 어떤 상태로 남는지, get_run 으로 상태를 찍어 보십시오.
try:
    with mlflow.start_run(run_name="중간에 멈춘 실험") as r:
        mlflow.log_param("x", 1)
        1 / 0
except ZeroDivisionError as e:
    print("오류:", e)
print("상태:", mlflow.get_run(r.info.run_id).info.status)
# ── 결과 ──
# 🏃 View run 중간에 멈춘 실험 at: http://127.0.0.1:5000/#/experiments/1/runs/bde10076e64d47a6b1f5fda5b12466de
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/1
# 오류: division by zero
# 상태: FAILED
# → FAILED. 학습이 중간에 죽은 실험도 지워지지 않고 "실패" 로 남습니다. 파트 3 의 Airflow 가 밤새 자동으로 다시 학습하다 실패하면, 아침에 MLflow 에서
#   FAILED 줄을 보고 알아챕니다.


# %% [03-9] 브라우저에서 확인하십시오. localhost:5000 → 왼쪽 위 Model training → Experiments 의 p2-first-steps → 왼쪽 Runs → 가운데
#    표에서 run 다섯 개의 이름 · 상태 · 만든 시각을 보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)
# → Run Name 칸에 첫 기록 · 파트1 최종 모델 · 나무 수에 따른 F1 · 설정 두 번 · 중간에 멈춘 실험. 상태 아이콘이 초록 체크(FINISHED)와 빨간
#   X(FAILED)로 나뉩니다. 표 위의 Columns 버튼에서 params · metrics 칸을 골라 보이게 할 수 있습니다.
