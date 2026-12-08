# ==============================================================================
#  파트 2 · STEP 02  설치와 MLflow 서버 켜기 — 터미널이 하나 늘어난다
#  C:\mlcamp\answer\p2_s02_setup.py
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
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000


# %% [02-1] 파트 2 에서 쓸 패키지 다섯 개(mlflow · fastapi · uvicorn · onnxruntime · PIL)의 버전을 한 줄씩 찍으십시오.
import fastapi, uvicorn, onnxruntime, PIL
for m in [mlflow, fastapi, uvicorn, onnxruntime, PIL]:
    print(m.__name__, m.__version__)
# ── 결과 ──
# mlflow 3.17.2
# fastapi 0.162.0
# uvicorn 0.54.0
# onnxruntime 1.31.1
# PIL 13.0.0
# → 버전이 requirements_p2.txt 와 같아야 합니다. PIL 은 설치 이름이 pillow 입니다 — 파트 1 의 scikit-learn / sklearn 과 같은
#   경우입니다.


# %% [02-2] MLflow 서버가 살아 있는지 주소로 직접 물어보십시오. (requests.get 으로 http://127.0.0.1:5000/health)
import requests
r = requests.get("http://127.0.0.1:5000/health")
print(r.status_code, r.text)
# ── 결과 ──
# 200 OK
# → 200 OK. 서버들은 보통 /health 라는 "살아 있니?" 주소를 둡니다. 2부에서 우리가 만드는 API 에도 똑같이 /health 를 만듭니다. 파트 5 의 쿠버네티스는 이
#   주소를 몇 초마다 찔러 보고, 대답이 없으면 서버를 다시 켭니다.


# %% [02-3] MLflow 서버에 들어 있는 실험 묶음(experiment)을 전부 찍으십시오. (mlflow.search_experiments)
for e in mlflow.search_experiments():
    print(e.experiment_id, e.name, e.artifact_location)
# ── 결과 ──
# 0 Default mlflow-artifacts:/0
# → 처음에는 Default 하나뿐입니다. artifact_location 의 mlflow-artifacts:/ 는 "서버가 맡아서 C:\mlcamp\mlartifacts 에 저장한다"
#   는 뜻입니다. 셀은 파일을 서버로 보내기만 하면 됩니다.


# %% [02-4] 파트 1 이 넘긴 파일 세 개와 이번에 받은 이미지 모델 파일이 있는지 확인하십시오.
need = ["models/fraud_rf.joblib", "models/fraud_rf_meta.json", "data/sample_tx.json",
        "models/resnet18-v1-7.onnx", "data/imagenet_labels.txt"]
for f in need:
    print(("있음 " if os.path.exists(f) else "없음 ") + f)
print("사진:", sorted(os.listdir("data/images")))
# ── 결과 ──
# 있음 models/fraud_rf.joblib
# 있음 models/fraud_rf_meta.json
# 있음 data/sample_tx.json
# 있음 models/resnet18-v1-7.onnx
# 있음 data/imagenet_labels.txt
# 사진: ['apple.jpg', 'baboon.jpg', 'dog.jpg', 'fruits.jpg', 'orange.jpg']
# → 앞의 세 개가 "없음" 이면 파트 1 의 answer\s10_save.py 를 처음부터 실행하면 만들어집니다. 뒤의 두 개와 사진은 ③ 실습 표의 3 입니다.


# %% [02-5] 일부러 틀려 보십시오. 주소를 5001 번(아무도 없는 문)으로 바꿔 실험 묶음을 만들어 보십시오. 그리고 5000 번으로 되돌리십시오.
mlflow.set_tracking_uri("http://127.0.0.1:5001")
try:
    mlflow.set_experiment("wrong-port")
except Exception as e:
    print(type(e).__name__, ":", str(e)[:150], "…")
mlflow.set_tracking_uri("http://127.0.0.1:5000")
print("되돌림:", mlflow.get_tracking_uri())
# ── 결과 ──
# MlflowException : API request to http://127.0.0.1:5001/api/2.0/mlflow/experiments/get-by-name failed with exception HTTPConnectionPool(host='127.0.0.1', port=5001): Max …
# 되돌림: http://127.0.0.1:5000
# → MlflowException … Max retries exceeded … Connection refused. 서버가 꺼져 있을 때도 똑같은 오류가 납니다. 이 오류가 보이면
#   코드보다 먼저 터미널 ① 이 살아 있는지 봅니다. [준비] 셀의 MLFLOW_HTTP_REQUEST_MAX_RETRIES=1 이 없으면 이 오류가 나기까지 4분 넘게
#   기다립니다(되풀이해서 다시 붙어 보기 때문).
