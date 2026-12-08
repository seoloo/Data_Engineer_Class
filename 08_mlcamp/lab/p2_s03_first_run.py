# ==============================================================================
#  파트 2 · STEP 03  첫 기록 — 실험 묶음 · run · 설정 · 점수
#  C:\mlcamp\lab\p2_s03_first_run.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다.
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

import joblib
model = joblib.load("models/fraud_rf.joblib")            # 파트 1 STEP 10 의 모델 (나무 50그루)
with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    meta = json.load(f)
print("파트 1 모델:", meta["params"], meta["metrics"])


# %% [03-1] 연습용 실험 묶음 p2-first-steps 를 만들고(이미 있으면 그것을 고름), 번호와 이름을 찍으십시오.
exp = mlflow.set_experiment("p2-first-steps")
print(exp.experiment_id, exp.name)


# %% [03-2] run 하나를 열어 n_estimators=50 을 설정으로, f1=0.8757 을 점수로 적고, run 번호를 찍으십시오. run 이름은 "첫 기록".

with mlflow.start_run(run_name="첫 기록") as run:
    mlflow.log_param("n_estimators", 50)
    mlflow.log_metric("f1", 0.8757)
print("run_id:", run.info.run_id)
# 송장(meta)



# %% [03-3] 파트 1 의 송장(meta)에 있는 설정과 점수를 log_params · log_metrics 로 한꺼번에 적으십시오. run 이름은 "파트1 최종 모델".
with mlflow.start_run(run_name="파트1 최종 모델") as run:
    mlflow.log_params(meta["params"])
    mlflow.log_param("threshold", meta["threshold"])
    mlflow.log_metrics(meta["metrics"])
print(run.info.run_name, "→ 설정", len(meta["params"]) + 1, "개 · 점수", len(meta["metrics"]), "개")



# %% [03-4] 같은 run 에 꼬리표 세 개를 붙이십시오 — 만든 사람(author), 데이터(data), 단계(stage). 이미 닫힌 run 은 run_id 로 다시 열어 이어 적습니다.
with mlflow.start_run(run_id=run.info.run_id):      # 방금 run을 다시 열어 이어 적기
    mlflow.set_tags({"author": "홍길동", "data": "creditcard.csv", "stage": "part1"})
print(mlflow.get_run(run.info.run_id).data.tags["author"])




# %% [03-5] 이 실험 묶음의 run 들을 표(DataFrame)로 꺼내, 이름 · 상태 · 설정 n_estimators · 점수 f1 칸만 보십시오. (mlflow.search_runs)
runs = mlflow.search_runs(experiment_names=["p2-first-steps"])  # search_runs -> df 만듦
runs[["tags.mlflow.runName", "status", "params.n_estimators", "metrics.f1"]]




# %% [03-6] 파트 1 모델(나무 50그루)에서 앞의 나무 k 그루만 써서 사기 확률을 내면 F1 이 어떻게 변하는지, k = 1, 5, 10, 20, 30, 40, 50 마다 step 을
#    붙여 같은 이름(f1_by_trees)으로 적으십시오.
from sklearn.metrics import f1_score
with mlflow.start_run(run_name="나무 수에 따른 F1"):
    for k in [1, 5, 10, 20, 30, 40, 50]:
        proba = np.mean([t.predict_proba(X_test.values)[:, 1] for t in model.estimators_[:k]], axis=0)
        f1 = f1_score(y_test, (proba >= 0.5).astype(int))
        mlflow.log_metric("f1_by_trees", f1, step=k)
        print(k, "그루 → F1", round(f1, 4))




# %% [03-7] 일부러 틀려 보십시오. run 하나에서 n_estimators 를 50 으로 적은 뒤 100 으로 다시 적어 보십시오.
with mlflow.start_run(run_name="설정 두 번") as r:
    mlflow.log_param("n_estimators", 50)
    try:
        mlflow.log_param("n_estimators", 100)
    except Exception as e:
        print(type(e).__name__, ":", str(e).splitlines()[0][:160])




# %% [03-8] 일부러 틀려 보십시오. run 안에서 오류(1 / 0)가 나면 그 run 이 어떤 상태로 남는지, get_run 으로 상태를 찍어 보십시오.
try:
    with mlflow.start_run(run_name="중간에 멈춘 실험") as r:
        mlflow.log_param("x", 1)
        1 / 0
except ZeroDivisionError as e:
    print("오류:", e)
print("상태:", mlflow.get_run(r.info.run_id).info.status)




# %% [03-9] 브라우저에서 확인하십시오. localhost:5000 → 왼쪽 위 Model training → Experiments 의 p2-first-steps → 왼쪽 Runs → 가운데
#    표에서 run 다섯 개의 이름 · 상태 · 만든 시각을 보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)
