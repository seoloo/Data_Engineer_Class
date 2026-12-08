# ==============================================================================
#  파트 2 · STEP 05  모델 파일까지 기록 — log_model · 그림 · 송장
#  C:\mlcamp\lab\p2_s05_log_model.py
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

mlflow.set_experiment("fraud-detection")
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)                                 # 파트 1 STEP 10 의 시험용 거래 5건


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
    mlflow.log_metrics({"recall": recall_score(y_test, pred), 
                        "precision": precision_score(y_test, pred),
                        "f1": f1_score(y_test, pred), 
                        "ap": average_precision_score(y_test, proba)})
    info = mlflow.sklearn.log_model(final, name="model", input_example=X_train.head(3),
                                    skops_trusted_types=["sklearn.tree._tree.Tree"])
RUN_ID, MODEL_URI = run.info.run_id, info.model_uri
print("run_id   :", RUN_ID)
print("model_uri:", MODEL_URI)




# %% [05-2] 일부러 틀려 보십시오. 안전 목록(skops_trusted_types) 없이 같은 모델을 새 run 에 기록해 보십시오.
with mlflow.start_run(run_name="안전 목록 없이"):
    try:
        mlflow.sklearn.log_model(final, name="model")
    except Exception as e:
        print(type(e).__name__, ":", str(e).splitlines()[0][:170])




 # %% [05-3] 닫힌 run final-50-12 를 다시 열어, 혼동 행렬 그림을 confusion_matrix.png 로 붙이십시오. (ConfusionMatrixDisplay →
#    mlflow.log_figure)

from sklearn.metrics import ConfusionMatrixDisplay
fig, ax = plt.subplots(figsize=(4, 4))
ConfusionMatrixDisplay.from_predictions(y_test, pred, display_labels=["정상", "사기"], ax=ax, colorbar=False)
ax.set_title("final-50-12 혼동 행렬")
with mlflow.start_run(run_id=RUN_ID):
    mlflow.log_figure(fig, "confusion_matrix.png")
plt.show()



# %% [05-4] 같은 run 에 파트 1 의 송장(fraud_rf_meta.json)을 사전으로, 시험용 거래 파일(data/sample_tx.json)을 파일로 붙이십시오. (log_dict
#    · log_artifact)
with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    meta = json.load(f)
with mlflow.start_run(run_id=RUN_ID):
    mlflow.log_dict(meta, "part1/fraud_rf_meta.json")
    mlflow.log_artifact("data/sample_tx.json", artifact_path="part1")
print("붙임: part1/fraud_rf_meta.json · part1/sample_tx.json")




# %% [05-5] 이 run 에 붙은 파일 목록을 찍고, model 폴더 안도 한 단계 들어가 보십시오. (MlflowClient().list_artifacts)
from mlflow import MlflowClient
client = MlflowClient()
for a in client.list_artifacts(RUN_ID):
    print("run 안:", a.path, "(폴더)" if a.is_dir else "")
for a in mlflow.artifacts.list_artifacts(artifact_uri=MODEL_URI):
    print("모델 안:", a.path, a.file_size)




# %% [05-6] 서버에서 모델을 다시 불러(mlflow.sklearn.load_model) 시험용 거래 5건의 사기 확률을 구하고, 정답과 나란히 찍으십시오.
# joblib -> MLflow 검증
m = mlflow.sklearn.load_model(MODEL_URI)    # 서버에서 불러옴
txs = pd.DataFrame([s["tx"] for s in samples])
for s, p in zip(samples, m.predict_proba(txs)[:, 1]):
    print("정답", s["label"], "→ 확률", round(p, 3))




# %% [05-7] 이 모델의 서명(signature)을 읽어, 받는 칸 이름 앞 다섯 개와 자료형, 받는 칸 수를 찍으십시오. (mlflow.models.get_model_info)
# 서명을 만드는 이유 - 머신러닝 본다는 딥러닝에서 주로 쓰기 때문에
# 나는 이런 칸은 이런 자료형으로 받는다!
sig = mlflow.models.get_model_info(MODEL_URI).signature
inputs = sig.inputs.to_dict()
print("받는 칸:", len(inputs), "개")
for c in inputs[:5]:
    print(" ", c["name"], c["type"])





# %% [05-8] 일부러 틀려 보십시오. 범용 방식(mlflow.pyfunc.load_model)으로 불러온 모델에 Amount 칸이 빠진 거래를 넣어 보십시오.
