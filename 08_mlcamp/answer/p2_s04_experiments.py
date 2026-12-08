# ==============================================================================
#  파트 2 · STEP 04  실험 노트를 MLflow 로 — 파트 1 STEP 09 를 다시
#  C:\mlcamp\answer\p2_s04_experiments.py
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
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [초기화] 이 STEP 을 처음 시작할 때 한 번만 — 중간에 다시 누르면 지금까지 만든 것이 지워집니다
exp = mlflow.set_experiment("fraud-detection")
old = mlflow.search_runs(experiment_names=["fraud-detection"])
for rid in old["run_id"] if len(old) else []:
    mlflow.delete_run(rid)
print("지운 run:", len(old), "개")
# ── 결과 ──
# 지운 run: 0 개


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
        model.fit(X_train, y_train)
        proba = model.predict_proba(X_test)[:, 1]
        pred = (proba >= 0.5).astype(int)
        m = {"train_sec": round(time.time() - t0, 1),
             "recall": recall_score(y_test, pred), "precision": precision_score(y_test, pred),
             "f1": f1_score(y_test, pred), "ap": average_precision_score(y_test, proba)}
        mlflow.log_metrics(m)
    return m
print("run_mlflow 준비 끝")
# ── 결과 ──
# run_mlflow 준비 끝
# → 파트 1 의 run() 과 나란히 놓고 보여 주십시오. 바뀐 것은 with 한 줄과 log_ 두 줄뿐입니다. run 이름은 short 사전으로 줄인 글자입니다 — n50_d12 ·
#   n100_d12_cwbalanced.


# %% [04-2] 설정 네 개로 실험하십시오 — 10그루 · 50그루 깊이 12 · 100그루 깊이 8 · 100그루 깊이 12 + balanced. 설정마다 F1 을 찍으십시오.
grid = [{"n_estimators": 10},
        {"n_estimators": 50, "max_depth": 12},
        {"n_estimators": 100, "max_depth": 8},
        {"n_estimators": 100, "max_depth": 12, "class_weight": "balanced"}]
for p in grid:
    m = run_mlflow(p)
    print(p, "→ F1", round(m["f1"], 4), "·", m["train_sec"], "초")
# ── 결과 ──
# 🏃 View run n10 at: http://127.0.0.1:5000/#/experiments/2/runs/e60a3ca356334892b13d24c1539d6397
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# {'n_estimators': 10} → F1 0.8757 · 9.4 초
# 🏃 View run n50_d12 at: http://127.0.0.1:5000/#/experiments/2/runs/82ed1491ee024192a2f0ed958a02cb7d
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# {'n_estimators': 50, 'max_depth': 12} → F1 0.8757 · 32.5 초
# 🏃 View run n100_d8 at: http://127.0.0.1:5000/#/experiments/2/runs/4699930aab704c2b97317102cdd33fde
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# {'n_estimators': 100, 'max_depth': 8} → F1 0.8603 · 43.7 초
# 🏃 View run n100_d12_cwbalanced at: http://127.0.0.1:5000/#/experiments/2/runs/58f3f1bc438a49b197220efe924c22f0
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# {'n_estimators': 100, 'max_depth': 12, 'class_weight': 'balanced'} → F1 0.7678 · 31.5 초
# → 50그루 · 깊이 12 는 파트 1 STEP 09 와 같은 숫자입니다(같은 데이터 · 같은 random_state). 10그루는 파트 1 07-8(F1 0.8619)과 다릅니다 —
#   07-8 은 predict(확률이 딱 0.5 면 정상), 여기는 proba >= 0.5(딱 0.5 면 사기)로 판정했기 때문입니다. 나무가 10그루면 5 대 5 동점이 생깁니다.
#   브라우저를 새로 고치면 fraud-detection 에 run 네 개.


# %% [04-3] fraud-detection 의 run 을 F1 이 높은 순서로 꺼내, 이름 · 학습초 · 재현율 · 정밀도 · F1 · AP 칸만 보십시오. (search_runs 의
#    order_by)
runs = mlflow.search_runs(experiment_names=["fraud-detection"], order_by=["metrics.f1 DESC", "metrics.ap DESC"])
cols = ["tags.mlflow.runName", "metrics.train_sec", "metrics.recall", "metrics.precision", "metrics.f1", "metrics.ap"]
runs[cols].round(4)
# ── 결과 ──
#    tags.mlflow.runName  metrics.train_sec  metrics.recall  metrics.precision  metrics.f1  \
# 0              n50_d12               32.5          0.8265             0.9310      0.8757   
# 1                  n10                9.4          0.8265             0.9310      0.8757   
# 2              n100_d8               43.7          0.7857             0.9506      0.8603   
# 3  n100_d12_cwbalanced               31.5          0.8265             0.7168      0.7678   
#
#    metrics.ap  
# 0      0.8695  
# 1      0.8464  
# 2      0.8586  
# 3      0.8236  
# → F1 이 같은 둘(n50_d12 · n10)은 AP 로 한 번 더 줄 세웠습니다(order_by 에 두 번째 기준). 파트 1 의 experiments.csv 를
#   pd.read_csv 로 읽은 것과 같은 표입니다. 다른 점 — 셀을 다시 실행해도 줄이 두 번 생기지 않고, 지운 run 은 빠집니다.


# %% [04-4] 브라우저에서 비교하십시오. fraud-detection → Runs → 표 왼쪽 체크 칸으로 n10 · n50_d12 · n100_d8 · n100_d12_cwbalanced 네
#    개를 고르고 → 표 위에 생기는 Compare 버튼 → Visualizations 의 Parallel Coordinates Plot 에서 Metrics 칸에 f1 을 더해
#    보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)
# → run 하나가 선 하나입니다. 왼쪽 세로축들은 설정(class_weight · max_depth · n_estimators), 오른쪽 축은 점수 — 선을 따라가면 "어떤 설정이
#   어떤 점수로 이어졌나" 가 한눈에 보입니다(그림은 처음 열었을 때의 train_sec 화면). 아래 Run details 표에 숫자가 나란히 있습니다. Compare 버튼은 run
#   을 두 개 이상 골라야 나타납니다. 이 화면에서 나온 결론(50그루 · 깊이 12)이 STEP 05 의 최종 모델입니다.


# %% [04-5] 조건으로 run 을 찾으십시오. F1 이 0.87 보다 크고 max_depth 가 12 인 run 만. (filter_string — 설정은 글자라 따옴표)
found = mlflow.search_runs(experiment_names=["fraud-detection"],
                           filter_string="metrics.f1 > 0.87 and params.max_depth = '12'")
found[["tags.mlflow.runName", "metrics.f1"]]
# ── 결과 ──
#   tags.mlflow.runName  metrics.f1
# 0             n50_d12    0.875676
# → 한 줄(n50_d12). 깊이 12 인 run 은 둘이지만 balanced 쪽은 F1 이 0.77 이라 빠졌습니다. 설정 쪽 '12' 의 따옴표를 빼면 오류가 납니다(설정은 글자로
#   저장되므로). 실험이 수백 개 쌓이면 이 한 줄로 고릅니다 — SQL 의 WHERE 와 같습니다.


# %% [04-5 바꿔 보기 ①] params.max_depth = 12 처럼 따옴표 없이 찾아 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
try:
    mlflow.search_runs(experiment_names=["fraud-detection"], filter_string="params.max_depth = 12")
except Exception as e:
    print(type(e).__name__, ":", str(e).splitlines()[0][:160])
# ── 결과 ──
# RestException : INVALID_PARAMETER_VALUE: Expected a quoted string value for parameter (e.g. 'my-value'). Got value 12
# → 바꾸면 → RestException — Expected a quoted string value … Got value 12 → MLflow 가 설정을 모두 글자로 저장하기
#   때문입니다. 숫자로 비교하고 싶은 값(학습 시간 등)은 처음부터 metric 으로 적습니다 — 04-1 에서 train_sec 을 metric 으로 적은 이유입니다.


# %% [04-6] F1 이 가장 높은 run 의 번호를 꺼내 get_run 으로 다시 읽고, 설정 · 점수 · 자동으로 붙은 꼬리표 중 mlflow.source.name 을 찍으십시오.
best_id = runs.iloc[0]["run_id"]
best = mlflow.get_run(best_id)
print("설정:", best.data.params)
print("F1:", round(best.data.metrics["f1"], 4))
print("자동 꼬리표:", sorted(k for k in best.data.tags if k.startswith("mlflow.")))
# ── 결과 ──
# 설정: {'n_estimators': '50', 'max_depth': '12'}
# F1: 0.8757
# 자동 꼬리표: ['mlflow.runName', 'mlflow.source.name', 'mlflow.source.type', 'mlflow.user']
# → 설정이 '50' 처럼 글자로 돌아오는 것을 보십시오. 자동 꼬리표 mlflow.user(누가) · mlflow.source.name(어느 파일에서) ·
#   mlflow.source.type 은 우리가 적지 않았는데도 남아 있습니다 — 브라우저에서 이 run 을 열면 값이 보입니다. 파트 1 09-6 의 "누가 · 어디서" 가
#   채워졌습니다.


# %% [04-7] 학습 데이터를 기록하십시오. mlflow.data.from_pandas 로 X_train 에 정답을 붙인 표를 데이터셋으로 만들고(이름 creditcard-train · 출처
#    data/creditcard.csv), 새 run "데이터 기록" 에 log_input 하십시오. 데이터의 지문(digest)을 찍으십시오.
train_df = X_train.assign(Class=y_train)
ds = mlflow.data.from_pandas(train_df, source="data/creditcard.csv", name="creditcard-train", targets="Class")
with mlflow.start_run(run_name="데이터 기록"):
    mlflow.log_input(ds, context="training")
print("이름:", ds.name, "· 지문:", ds.digest, "· 모양:", train_df.shape)
# ── 결과 ──
# 🏃 View run 데이터 기록 at: http://127.0.0.1:5000/#/experiments/2/runs/5ab3957253ba415db95a3ef7a9042296
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# 이름: creditcard-train · 지문: c40e32d3 · 모양: (227845, 31)
# (경고) UserWarning: The specified dataset source can be interpreted in multiple ways: LocalArtifactDatasetSource, LocalArtifactDatasetSource. MLflow will assume that this is a LocalArtifactDatasetSource source.
# (경고) Pandas4Warning: Starting with pandas version 4.0 all arguments of all will be keyword-only.
# (경고) UserWarning: Hint: Inferred schema contains integer column(s). Integer columns in Python cannot represent missing values. If your input data contains missing values at inference time, it will be encoded as floats and will cause a  …
# → 지문(digest)은 데이터 내용으로 만든 짧은 글자입니다. 데이터가 한 줄이라도 바뀌면 지문이 바뀝니다. 파트 3 에서 새 데이터로 다시 학습할 때, 어느 모델이 어느 데이터로
#   학습됐는지를 이 지문으로 구분합니다. 주황 경고 세 개는 mlflow 안쪽 사정(출처 해석 · pandas 4 예고 · 정수 칸)이라 무시해도 됩니다.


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
# ── 결과 ──
# 🏃 View run 자동 기록 at: http://127.0.0.1:5000/#/experiments/2/runs/34bbf046448f4635a73f24f9d9e23f79
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# 설정 13 개: ['ccp_alpha', 'class_weight', 'criterion', 'max_depth', 'max_features'] …
# 점수: ['training_accuracy_score', 'training_f1_score', 'training_log_loss', 'training_precision_score', 'training_recall_score', 'training_roc_auc', 'training_score']
# (경고) FutureWarning: `y_pred` was renamed to `y_proba` in version 1.9 and will be removed in 1.11. Use `y_proba` instead.
# → fit 한 줄만 했는데 설정이 열 몇 개, 점수가 다섯 개 적힙니다. 편하지만 점수가 training_ 으로 시작합니다 — 공부용 데이터로 잰 점수 라 시험 점수가 아닙니다.
#   그래서 이 과목은 시험 점수를 손으로 적는 방식(04-1)을 기본으로 씁니다.
