# ==============================================================================
#  파트 2 · STEP 06  모델 레지스트리 — 이름 · 버전 · 별명
#  C:\mlcamp\answer\p2_s06_registry.py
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

from mlflow import MlflowClient
client = MlflowClient()
exp = mlflow.set_experiment("fraud-detection")
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [초기화] 이 STEP 을 처음 시작할 때 한 번만 — 중간에 다시 누르면 지금까지 만든 것이 지워집니다
try:
    client.delete_registered_model("fraud_rf")
    print("fraud_rf 를 지우고 처음부터 시작합니다")
except Exception:
    print("fraud_rf 가 아직 없습니다 — 처음부터 시작합니다")
# ── 결과 ──
# fraud_rf 가 아직 없습니다 — 처음부터 시작합니다


# %% [06-1] STEP 05 의 run final-50-12 를 찾아(가장 최근 것) 그 모델을 fraud_rf 라는 이름으로 등록하십시오. 버전 번호를 찍으십시오. (모델 주소는
#    runs:/<run_id>/model)
found = mlflow.search_runs(experiment_names=["fraud-detection"],
                           filter_string="tags.mlflow.runName = 'final-50-12'",
                           order_by=["start_time DESC"])
final_run_id = found.iloc[0]["run_id"]
mv1 = mlflow.register_model(f"runs:/{final_run_id}/model", "fraud_rf")
print("등록:", mv1.name, "버전", mv1.version)
# ── 결과 ──
# 등록: fraud_rf 버전 1
# Successfully registered model 'fraud_rf'.
# Created version '1' of model 'fraud_rf'.
# → 버전 1. runs:/<run_id>/model 은 "그 run 에 model 이라는 이름으로 붙인 모델" 입니다. 같은 모델을 다시 등록하면 버전 2 가 새로 생깁니다 — 등록은
#   덮어쓰기가 아니라 언제나 새 버전입니다.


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
# ── 결과 ──
# 🏃 View run n100_d8-candidate at: http://127.0.0.1:5000/#/experiments/2/runs/1c56c9492af341719ddd9cba11d30cf5
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/2
# 등록된 버전: 2
# Registered model 'fraud_rf' already exists. Creating a new version of this model...
# Created version '2' of model 'fraud_rf'.
# (경고) Pandas4Warning: Operation with range is deprecated. In a future version these will be treated as scalar-like. To retain the old behavior, explicitly wrap in a Series instead.
# (경고) UserWarning: Hint: Inferred schema contains integer column(s). Integer columns in Python cannot represent missing values. If your input data contains missing values at inference time, it will be encoded as floats and will cause a  …
# → 버전 2. 기록과 등록을 한 번에 했습니다. 실무에서는 06-1 처럼 "먼저 기록 → 비교해 보고 → 쓸 만하면 등록" 하는 편이 안전합니다. 아무거나 다 등록하면 진열장이 창고가
#   됩니다.


# %% [06-3] fraud_rf 의 버전들을 표로 보십시오 — 버전 · run 번호 앞 8글자 · 상태 · 만든 시각. (client.search_model_versions)
from datetime import datetime
for v in sorted(client.search_model_versions("name='fraud_rf'"), key=lambda v: int(v.version)):
    print("버전", v.version, "· run", v.run_id[:8], "·", v.status, "·",
          datetime.fromtimestamp(v.creation_timestamp / 1000).strftime("%H:%M:%S"))
# ── 결과 ──
# 버전 1 · run 0b4eb262 · READY · 14:29:03
# 버전 2 · run 1c56c949 · READY · 14:29:51
# → 버전마다 어느 run 에서 왔는지가 남습니다. 버전 → run → 설정 · 점수 · 데이터 지문 — 모델 하나의 출생 기록을 끝까지 거슬러 올라갈 수 있습니다. 이것을
#   계보(lineage)라고 합니다.


# %% [06-4] 별명을 붙이십시오. 버전 1 에 champion, 버전 2 에 challenger. 그리고 등록된 모델의 별명 목록을 찍으십시오.
client.set_registered_model_alias("fraud_rf", "champion", "1")
client.set_registered_model_alias("fraud_rf", "challenger", "2")
print(client.get_registered_model("fraud_rf").aliases)
# ── 결과 ──
# {'challenger': '2', 'champion': '1'}
# → {'champion': '1', 'challenger': '2'}. 별명은 한 번에 한 버전만 가리킵니다. 같은 별명을 다른 버전에 붙이면 옮겨 갑니다(STEP 10). 브라우저
#   왼쪽 Model registry → fraud_rf 에서 버전마다 Aliases 칸에 @champion · @challenger 가 보입니다.


# %% [06-5] champion 과 challenger 를 별명으로 불러와 같은 시험지로 F1 · AP 를 비교하십시오. (models:/fraud_rf@champion)
from sklearn.metrics import average_precision_score
for alias in ["champion", "challenger"]:
    m = mlflow.sklearn.load_model(f"models:/fraud_rf@{alias}")
    proba = m.predict_proba(X_test)[:, 1]
    print(f"{alias:10s} F1 {f1_score(y_test, (proba >= 0.5).astype(int)):.4f} · AP {average_precision_score(y_test, proba):.4f}")
# ── 결과 ──
# champion   F1 0.8757 · AP 0.8695
# challenger F1 0.8603 · AP 0.8586
# → champion(버전 1)이 F1 · AP 모두 앞섭니다. 도전자가 이기지 못했으니 별명은 그대로 둡니다. "도전자를 등록 → 같은 시험지로 비교 → 이기면 champion 을
#   옮긴다" — 파트 3 의 Airflow 가 자동으로 다시 학습한 모델도 이 순서를 그대로 밟습니다.


# %% [06-6] 버전 1 에 설명과 꼬리표를 붙이십시오. 설명은 "50그루 · 깊이 12 · 파트 1 최종 모델", 꼬리표는 validated=yes. 그리고 다시 읽어 찍으십시오.
client.update_model_version("fraud_rf", "1", description="50그루 · 깊이 12 · 파트 1 최종 모델")
client.set_model_version_tag("fraud_rf", "1", "validated", "yes")
v = client.get_model_version("fraud_rf", "1")
print(v.description, "·", v.tags)
# ── 결과 ──
# 50그루 · 깊이 12 · 파트 1 최종 모델 · {'validated': 'yes'}
# → 버전 하나하나에 "누가 검증했는지 · 왜 올렸는지" 를 남깁니다. 팀에서 "champion 이 왜 1번이죠?" 라는 질문이 나오면 여기를 보여 줍니다.


# %% [06-7] 버전 번호로도, 별명으로도 불러올 수 있는지 보십시오. models:/fraud_rf/1 과 models:/fraud_rf@champion 이 같은 모델(같은 나무 수 ·
#    깊이)인지 찍으십시오.
a = mlflow.sklearn.load_model("models:/fraud_rf/1")
b = mlflow.sklearn.load_model("models:/fraud_rf@champion")
print((a.n_estimators, a.max_depth), (b.n_estimators, b.max_depth))
print("champion 은 지금 버전", client.get_model_version_by_alias("fraud_rf", "champion").version)
# ── 결과 ──
# (50, 12) (50, 12)
# champion 은 지금 버전 1
# → 같습니다. 버전 번호로 부르면 "언제나 그 버전", 별명으로 부르면 "지금 그 이름표가 붙은 버전" 입니다. 서비스는 별명으로, 재현 실험은 버전 번호로 부릅니다.


# %% [06-8] 옛 방식도 한 번 보십시오. 버전 2 를 Staging 단계로 올리는 transition_model_version_stage 를 실행하고, 뜨는 경고와 바뀐 단계를 찍으십시오.
client.transition_model_version_stage("fraud_rf", "2", "Staging")
print("버전 2 단계:", client.get_model_version("fraud_rf", "2").current_stage)
# ── 결과 ──
# 버전 2 단계: Staging
# (경고) FutureWarning: ``mlflow.tracking.client.MlflowClient.transition_model_version_stage`` is deprecated since 2.9.0. Model registry stages will be removed in a future major release. To learn more about the deprecation of model registr …
# → 실행은 되지만 FutureWarning — 2.9 부터 권하지 않고 다음 큰 버전에서 없어진다. 인터넷 강의 · 책 · AI 가 써 주는 코드에는 아직 이 방식이 많습니다. 보이면
#   별명(set_registered_model_alias)으로 바꿔 쓰십시오. 짝: Staging ≒ challenger, Production ≒ champion.


# %% [06-9] 일부러 틀려 보십시오. 없는 별명 models:/fraud_rf@best 로 모델을 불러와 보십시오.
try:
    mlflow.sklearn.load_model("models:/fraud_rf@best")
except Exception as e:
    print(type(e).__name__, ":", str(e).splitlines()[0][:150])
# ── 결과 ──
# RestException : INVALID_PARAMETER_VALUE: Registered model alias best not found.
# → RestException — Registered model alias best not found. 2부의 API 가 시작할 때 이 오류가 나면 서버가 아예 뜨지 않습니다. 별명의
#   철자와, 별명이 실제로 붙어 있는지(06-4)를 먼저 봅니다.
