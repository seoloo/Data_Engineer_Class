# ==============================================================================
#  파트 2 · STEP 04  실험 노트를 MLflow 로 — 파트 1 STEP 09 를 다시
#  C:\mlcamp\lab\p2_s04_experiments.py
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


# %% [초기화] 이 STEP 을 처음 시작할 때 한 번만 — 중간에 다시 누르면 지금까지 만든 것이 지워집니다
exp = mlflow.set_experiment("fraud-detection")
old = mlflow.search_runs(experiment_names=["fraud-detection"])
for rid in old["run_id"] if len(old) else []:
    mlflow.delete_run(rid)
print("지운 run:", len(old), "개")


# %% [04-1] 파트 1 의 run(params) 를 MLflow 판 run_mlflow(params) 로 만드십시오. run 이름은 설정을 이어 붙인 글자(예: n50_d12), 설정 ·
#    학습초 · 재현율 · 정밀도 · F1 · AP 를 적고, 점수 사전을 돌려줍니다.
import time
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import recall_score, precision_score, f1_score, average_precision_score

def run_mlflow(params):
    short = {"n_estimators": "n", "max_depth": "d", "class_weight": "cw"}
    name = "_".join(f"{short[k]}{v}" for k, v in params.items())      # n_estimators=50 → n50
    with mlflow.start_run(run_name=name):
        mlflow.log_params(params)
        model = RandomForestClassifier(n_jobs=-1, random_state=42, **params)
        t0 = time.time()
        model.fit(X_train, y_train)                         # 학습
        proba = model.predict_proba(X_test)[:, 1]           # 사기확률
        pred = (proba >= 0.5).astype(int)                   # 기준선
        m = {"train_sec": round(time.time() - t0, 1),
             "recall": recall_score(y_test, pred), 
             "precision": precision_score(y_test, pred),
             "f1": f1_score(y_test, pred), 
             "ap": average_precision_score(y_test, proba)}
        mlflow.log_metrics(m)
    return m
print("run_mlflow 준비 끝")




# %% [04-2] 설정 네 개로 실험하십시오 — 10그루 · 50그루 깊이 12 · 100그루 깊이 8 · 100그루 깊이 12 + balanced. 설정마다 F1 을 찍으십시오.
grid = [{"n_estimators": 10},
        {"n_estimators": 50, "max_depth": 12},
        {"n_estimators": 100, "max_depth": 8},
        {"n_estimators": 100, "max_depth": 12, "class_weight": "balanced"}]
for p in grid:
    m = run_mlflow(p)
    print(p, "→ F1", round(m["f1"], 4), "·", m["train_sec"], "초")




# %% [04-3] fraud-detection 의 run 을 F1 이 높은 순서로 꺼내, 이름 · 학습초 · 재현율 · 정밀도 · F1 · AP 칸만 보십시오. (search_runs 의
#    order_by)
runs = mlflow.search_runs(experiment_names=["fraud-detection"], order_by=["metrics.f1 DESC", "metrics.ap DESC"])
cols = ["tags.mlflow.runName", "metrics.train_sec", "metrics.recall", "metrics.precision", "metrics.f1", "metrics.ap"]
runs[cols].round(4)




# %% [04-4] 브라우저에서 비교하십시오. fraud-detection → Runs → 표 왼쪽 체크 칸으로 n10 · n50_d12 · n100_d8 · n100_d12_cwbalanced 네
#    개를 고르고 → 표 위에 생기는 Compare 버튼 → Visualizations 의 Parallel Coordinates Plot 에서 Metrics 칸에 f1 을 더해
#    보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)


# %% [04-5] 조건으로 run 을 찾으십시오. F1 이 0.87 보다 크고 max_depth 가 12 인 run 만. (filter_string — 설정은 글자라 따옴표)
found = mlflow.search_runs(experiment_names=["fraud-detection"],
                           filter_string="metrics.f1 > 0.87 and params.max_depth = '12'")
found[["tags.mlflow.runName", "metrics.f1"]]




# %% [04-5 바꿔 보기 ①] params.max_depth = 12 처럼 따옴표 없이 찾아 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [04-6] F1 이 가장 높은 run 의 번호를 꺼내 get_run 으로 다시 읽고, 설정 · 점수 · 자동으로 붙은 꼬리표 중 mlflow.source.name 을 찍으십시오.
best_id = runs.iloc[0]["run_id"]
best = mlflow.get_run(best_id)
print("설정:", best.data.params)
print("F1:", round(best.data.metrics["f1"], 4))
print("자동 꼬리표:", sorted(k for k in best.data.tags if k.startswith("mlflow.")))




# %% [04-7] 학습 데이터를 기록하십시오. mlflow.data.from_pandas 로 X_train 에 정답을 붙인 표를 데이터셋으로 만들고(이름 creditcard-train · 출처
#    data/creditcard.csv), 새 run "데이터 기록" 에 log_input 하십시오. 데이터의 지문(digest)을 찍으십시오.
train_df = X_train.assign(Class=y_train)
ds = mlflow.data.from_pandas(train_df, source="data/creditcard.csv", name="creditcard-train", targets="Class")
with mlflow.start_run(run_name="데이터 기록"):
    mlflow.log_input(ds, context="training")
print("이름:", ds.name, "· 지문:", ds.digest, "· 모양:", train_df.shape)


# %% [04-8] 자동 기록을 켜 보십시오. mlflow.sklearn.autolog() 다음에 결정 나무(max_depth=5)를 fit 만 하고, 자동으로 적힌 설정 개수와 점수 이름을
#    찍으십시오. 끝나면 끄십시오.
from sklearn.tree import DecisionTreeClassifier
mlflow.sklearn.autolog(log_models=False)
with mlflow.start_run(run_name="자동 기록") as r:
    DecisionTreeClassifier(max_depth=5, random_state=42).fit(X_train, y_train)
mlflow.sklearn.autolog(disable=True)
got = mlflow.get_run(r.info.run_id).data
print("설정", len(got.params), "개:", list(got.params)[:5], "…")
print("점수:", sorted(got.metrics))
# %%
