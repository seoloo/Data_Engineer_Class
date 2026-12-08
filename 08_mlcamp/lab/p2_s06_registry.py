# ==============================================================================
#  파트 2 · STEP 06  모델 레지스트리 — 이름 · 버전 · 별명
#  C:\mlcamp\lab\p2_s06_registry.py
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

from mlflow import MlflowClient
client = MlflowClient()
exp = mlflow.set_experiment("fraud-detection")


# %% [초기화] 이 STEP 을 처음 시작할 때 한 번만 — 중간에 다시 누르면 지금까지 만든 것이 지워집니다
try:
    client.delete_registered_model("fraud_rf")
    print("fraud_rf 를 지우고 처음부터 시작합니다")
except Exception:
    print("fraud_rf 가 아직 없습니다 — 처음부터 시작합니다")


# %% [06-1] STEP 05 의 run final-50-12 를 찾아(가장 최근 것) 그 모델을 fraud_rf 라는 이름으로 등록하십시오. 버전 번호를 찍으십시오. (모델 주소는
#    runs:/<run_id>/model)
found = mlflow.search_runs(experiment_names=["fraud-detection"],
                           filter_string="tags.mlflow.runName = 'final-50-12'",
                           order_by=["start_time DESC"])
final_run_id = found.iloc[0]["run_id"]
mv1 = mlflow.register_model(f"runs:/{final_run_id}/model", "fraud_rf")
print("등록:", mv1.name, "버전", mv1.version)




# %% [06-2] 도전자를 하나 만드십시오. 100그루 · 깊이 8 모델을 학습해 run "n100_d8-candidate" 에 기록하면서, log_model 의
#    registered_model_name 으로 곧바로 fraud_rf 에 등록하십시오. (학습 1분 안팎)
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import f1_score
with mlflow.start_run(run_name="n100_d8-candidate"):
    cand = RandomForestClassifier(n_estimators=100, max_depth=8, n_jobs=-1, random_state=42).fit(X_train, y_train)
    mlflow.log_params({"n_estimators": 100, "max_depth": 8, "threshold": 0.5})
    mlflow.log_metric("f1", f1_score(y_test, cand.predict(X_test)))
    info2 = mlflow.sklearn.log_model(cand, name="model", input_example=X_train.head(3),
                                     skops_trusted_types=["sklearn.tree._tree.Tree"],
                                     registered_model_name="fraud_rf")
print("등록된 버전:", info2.registered_model_version)




# %% [06-3] fraud_rf 의 버전들을 표로 보십시오 — 버전 · run 번호 앞 8글자 · 상태 · 만든 시각. (client.search_model_versions)
from datetime import datetime
for v in sorted(client.search_model_versions("name='fraud_rf'"), key=lambda v: int(v.version)):
    print("버전", v.version, "· run", v.run_id[:8], "·", v.status, "·",
          datetime.fromtimestamp(v.creation_timestamp / 1000).strftime("%H:%M:%S"))




# %% [06-4] 별명을 붙이십시오. 버전 1 에 champion, 버전 2 에 challenger. 그리고 등록된 모델의 별명 목록을 찍으십시오.
client.set_registered_model_alias("fraud_rf", "champion", "1")
client.set_registered_model_alias("fraud_rf", "challenger", "2")
print(client.get_registered_model("fraud_rf").aliases)




# %% [06-5] champion 과 challenger 를 별명으로 불러와 같은 시험지로 F1 · AP 를 비교하십시오. (models:/fraud_rf@champion)
from sklearn.metrics import average_precision_score
for alias in ["champion", "challenger"]:
    m = mlflow.sklearn.load_model(f"models:/fraud_rf@{alias}")
    proba = m.predict_proba(X_test)[:, 1]
    print(f"{alias:10s} F1 {f1_score(y_test, (proba >= 0.5).astype(int)):.4f} · AP {average_precision_score(y_test, proba):.4f}")





# %% [06-6] 버전 1 에 설명과 꼬리표를 붙이십시오. 설명은 "50그루 · 깊이 12 · 파트 1 최종 모델", 꼬리표는 validated=yes. 그리고 다시 읽어 찍으십시오.

client.update_model_version("fraud_rf", "1", description="50그루 · 깊이 12 · 파트 1 최종 모델")
client.set_model_version_tag("fraud_rf", "1", "validated", "yes")
v = client.get_model_version("fraud_rf", "1")
print(v.description, "·", v.tags)



# %% [06-7] 버전 번호로도, 별명으로도 불러올 수 있는지 보십시오. models:/fraud_rf/1 과 models:/fraud_rf@champion 이 같은 모델(같은 나무 수 ·
#    깊이)인지 찍으십시오.
a = mlflow.sklearn.load_model("models:/fraud_rf/1")
b = mlflow.sklearn.load_model("models:/fraud_rf@champion")
print((a.n_estimators, a.max_depth), (b.n_estimators, b.max_depth))
print("champion 은 지금 버전", client.get_model_version_by_alias("fraud_rf", "champion").version)





# %% [06-8] 옛 방식도 한 번 보십시오. 버전 2 를 Staging 단계로 올리는 transition_model_version_stage 를 실행하고, 뜨는 경고와 바뀐 단계를 찍으십시오.
client.transition_model_version_stage("fraud_rf", "2", "Staging")
print("버전 2 단계:", client.get_model_version("fraud_rf", "2").current_stage)




# %% [06-9] 일부러 틀려 보십시오. 없는 별명 models:/fraud_rf@best 로 모델을 불러와 보십시오.
