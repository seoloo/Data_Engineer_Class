# ==============================================================================
#  파트 2 · STEP 05  모델 파일까지 기록 — log_model · 그림 · 송장
#  C:\mlcamp\answer\p2_s05_log_model.py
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

mlflow.set_experiment("fraud-detection")
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)                                 # 파트 1 STEP 10 의 시험용 거래 5건
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [05-1] 최종 모델(50그루 · 깊이 12)을 학습시키고, run "final-50-12" 에 설정 · 점수 · 모델을 함께 기록하십시오. 모델은 name="model", 입력 예시는
#    X_train 앞 3줄, 안전 목록은 나무 부품 하나. 모델 주소(model_uri)와 run 번호를 찍으십시오.
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import recall_score, precision_score, f1_score, average_precision_score
PARAMS = {"n_estimators": 50, "max_depth": 12}
with mlflow.start_run(run_name="final-50-12") as run:
    final = RandomForestClassifier(n_jobs=-1, random_state=42, **PARAMS).fit(X_train, y_train)
    proba = final.predict_proba(X_test)[:, 1]
    pred = (proba >= 0.5).astype(int)
    mlflow.log_params({**PARAMS, "threshold": 0.5})
    mlflow.log_metrics({"recall": recall_score(y_test, pred), "precision": precision_score(y_test, pred),
                        "f1": f1_score(y_test, pred), "ap": average_precision_score(y_test, proba)})
    info = mlflow.sklearn.log_model(final, name="model", input_example=X_train.head(3),
                                    skops_trusted_types=["sklearn.tree._tree.Tree"])
RUN_ID, MODEL_URI = run.info.run_id, info.model_uri
print("run_id   :", RUN_ID)
print("model_uri:", MODEL_URI)
# ── 결과 ──
# 🏃 View run final-50-12 at: http://127.0.0.1:5000/#/experiments/2/runs/0b4eb26257ee404899b99aa326ec1498
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# run_id   : 0b4eb26257ee404899b99aa326ec1498
# model_uri: models:/m-caf66848443b40969ea25e706aa7ab68
# (경고) Pandas4Warning: Operation with range is deprecated. In a future version these will be treated as scalar-like. To retain the old behavior, explicitly wrap in a Series instead.
# (경고) UserWarning: Hint: Inferred schema contains integer column(s). Integer columns in Python cannot represent missing values. If your input data contains missing values at inference time, it will be encoded as floats and will cause a  …
# → model_uri 는 models:/m-… 모양입니다. 서버 안에서 이 모델을 가리키는 주소입니다. 학습은 30초 안팎, 기록은 몇 초 걸립니다. 입력 예시에서 서명을 자동으로
#   만들 때 "정수 칸" 경고가 뜰 수 있습니다(Time 칸) — 이 데이터에는 빈칸이 없어 상관없습니다.


# %% [05-2] 일부러 틀려 보십시오. 안전 목록(skops_trusted_types) 없이 같은 모델을 새 run 에 기록해 보십시오.
with mlflow.start_run(run_name="안전 목록 없이"):
    try:
        mlflow.sklearn.log_model(final, name="model")
    except Exception as e:
        print(type(e).__name__, ":", str(e).splitlines()[0][:170])
# ── 결과 ──
# MlflowException : The saved sklearn model references untrusted types. If you are sure loading these types is safe, set the 'skops_trusted_types' parameter when calling 'log_model' or 'save
# 🏃 View run 안전 목록 없이 at: http://127.0.0.1:5000/#/experiments/2/runs/9db8900815fa4fc19b5d5b71e7b76346
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# → MlflowException — The saved sklearn model references untrusted types … sklearn.tree._tree.Tree. 나무
#   모델의 부품(Tree)은 숫자로 "몇 번째 가지로 가라" 를 저장하는데, 누가 그 숫자를 조작하면 불러오는 프로그램이 죽을 수 있어서 MLflow 가 확인을 요구합니다. 우리가
#   방금 만든 모델이니 05-1 처럼 믿는다고 적으면 됩니다. 인터넷에서 받은 모델에는 함부로 적지 않습니다.


# %% [05-3] 닫힌 run final-50-12 를 다시 열어, 혼동 행렬 그림을 confusion_matrix.png 로 붙이십시오. (ConfusionMatrixDisplay →
#    mlflow.log_figure)
from sklearn.metrics import ConfusionMatrixDisplay
fig, ax = plt.subplots(figsize=(4, 4))
ConfusionMatrixDisplay.from_predictions(y_test, pred, display_labels=["정상", "사기"], ax=ax, colorbar=False)
ax.set_title("final-50-12 혼동 행렬")
with mlflow.start_run(run_id=RUN_ID):
    mlflow.log_figure(fig, "confusion_matrix.png")
plt.show()
# ── 결과 ──
# 🏃 View run final-50-12 at: http://127.0.0.1:5000/#/experiments/2/runs/0b4eb26257ee404899b99aa326ec1498
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# (그래프가 Interactive 창에 뜹니다)
# → 그림이 셀에도 뜨고 서버에도 붙습니다. 브라우저에서 이 run → Artifacts 탭을 열면 confusion_matrix.png 를 클릭해 볼 수 있습니다(05-5 의 화면).
#   숫자보다 그림이 빨리 읽히는 사람(팀장 · 업무 담당자)을 위한 기록입니다.


# %% [05-4] 같은 run 에 파트 1 의 송장(fraud_rf_meta.json)을 사전으로, 시험용 거래 파일(data/sample_tx.json)을 파일로 붙이십시오. (log_dict
#    · log_artifact)
with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    meta = json.load(f)
with mlflow.start_run(run_id=RUN_ID):
    mlflow.log_dict(meta, "part1/fraud_rf_meta.json")
    mlflow.log_artifact("data/sample_tx.json", artifact_path="part1")
print("붙임: part1/fraud_rf_meta.json · part1/sample_tx.json")
# ── 결과 ──
# 🏃 View run final-50-12 at: http://127.0.0.1:5000/#/experiments/2/runs/0b4eb26257ee404899b99aa326ec1498
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# 붙임: part1/fraud_rf_meta.json · part1/sample_tx.json
# → artifact_path 는 서버 안의 폴더 이름입니다. 파트 1 이 넘긴 바통 세 개가 이제 전부 서버의 한 run 안에 있습니다 — 모델(05-1) · 송장 · 시험용 거래.


# %% [05-5] 이 run 에 붙은 파일 목록을 찍고, model 폴더 안도 한 단계 들어가 보십시오. (MlflowClient().list_artifacts)
from mlflow import MlflowClient
client = MlflowClient()
for a in client.list_artifacts(RUN_ID):
    print("run 안:", a.path, "(폴더)" if a.is_dir else "")
for a in mlflow.artifacts.list_artifacts(artifact_uri=MODEL_URI):
    print("모델 안:", a.path, a.file_size)
# ── 결과 ──
# run 안: confusion_matrix.png 
# run 안: part1 (폴더)
# 모델 안: MLmodel 2681
# 모델 안: conda.yaml 243
# 모델 안: input_example.json 1905
# 모델 안: model.skops 1481899
# 모델 안: python_env.yaml 107
# 모델 안: requirements.txt 117
# 모델 안: serving_input_example.json 2896
# → run 안에는 그림과 part1 폴더, 모델 안에는 MLmodel · model.skops · requirements.txt · input_example.json 같은 파일이
#   있습니다. MLflow 3 은 모델을 run 의 Artifacts 가 아니라 따로(Logged model) 보관합니다 — 그래서 브라우저의 run → Artifacts 탭에는
#   model 폴더가 보이지 않고, 같은 화면의 Overview 에 Logged models 로 이어지는 링크가 있습니다. 실제 파일은 C:\mlcamp\mlartifacts 아래에
#   있습니다. MLmodel 은 사람이 읽을 수 있는 "이 모델을 여는 법" 입니다.


# %% [05-6] 서버에서 모델을 다시 불러(mlflow.sklearn.load_model) 시험용 거래 5건의 사기 확률을 구하고, 정답과 나란히 찍으십시오.
m = mlflow.sklearn.load_model(MODEL_URI)
txs = pd.DataFrame([s["tx"] for s in samples])
for s, p in zip(samples, m.predict_proba(txs)[:, 1]):
    print("정답", s["label"], "→ 확률", round(p, 3))
# ── 결과 ──
# 정답 0 → 확률 0.0
# 정답 0 → 확률 0.0
# 정답 0 → 확률 0.001
# 정답 1 → 확률 1.0
# 정답 1 → 확률 1.0
# → 파트 1 의 joblib 파일로 구한 확률과 같습니다(0 · 0 · 0.001 · 1 · 1). 이제 이 모델은 C:\mlcamp\models 의 파일이 아니라 서버 주소 로
#   불러옵니다. 다른 PC 에서도 같은 서버 주소만 알면 같은 모델을 불러올 수 있습니다.


# %% [05-7] 이 모델의 서명(signature)을 읽어, 받는 칸 이름 앞 다섯 개와 자료형, 받는 칸 수를 찍으십시오. (mlflow.models.get_model_info)
sig = mlflow.models.get_model_info(MODEL_URI).signature
inputs = sig.inputs.to_dict()
print("받는 칸:", len(inputs), "개")
for c in inputs[:5]:
    print(" ", c["name"], c["type"])
# ── 결과 ──
# 받는 칸: 30 개
#   Time double
#   V1 double
#   V2 double
#   V3 double
#   V4 double
# → 30칸 — 파트 1 의 meta["features"] 와 같은 순서입니다. 이 서명 덕분에 모델이 "나는 이런 칸을 이런 자료형으로 받는다" 를 스스로 알고, 다른 모양이 들어오면
#   거절합니다(05-8).


# %% [05-8] 일부러 틀려 보십시오. 범용 방식(mlflow.pyfunc.load_model)으로 불러온 모델에 Amount 칸이 빠진 거래를 넣어 보십시오.
pf = mlflow.pyfunc.load_model(MODEL_URI)
try:
    pf.predict(txs.drop(columns="Amount"))
except Exception as e:
    print(type(e).__name__, ": Failed to enforce schema … (30칸 서명이 길게 이어짐)")
    print("끝부분:", str(e).split("Error: ")[-1])
# ── 결과 ──
# MlflowException : Failed to enforce schema … (30칸 서명이 길게 이어짐)
# 끝부분: Model is missing inputs ['Amount'].
# → MlflowException — Failed to enforce schema … Model is missing inputs ['Amount']. 파트 1 STEP 10-7 에서
#   손으로 확인하던 것을 서명이 대신 막아 줍니다. pyfunc 는 "어떤 도구로 만든 모델이든 predict 하나로 쓰는" 범용 방식이라, 파트 4 · 5 에서 서빙 도구를 바꿀
#   때도 같은 검사가 따라갑니다.
