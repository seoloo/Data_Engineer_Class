# ==============================================================================
#  파트 2 · STEP 02  설치와 MLflow 서버 켜기 — 터미널이 하나 늘어난다
#  C:\mlcamp\lab\p2_s02_setup.py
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


# %% [02-1] 파트 2 에서 쓸 패키지 다섯 개(mlflow · fastapi · uvicorn · onnxruntime · PIL)의 버전을 한 줄씩 찍으십시오.
import fastapi, uvicorn, onnxruntime, PIL
for m in [mlflow, fastapi, uvicorn, onnxruntime, PIL]:
    print(m.__name__, m.__version__)




# %% [02-2] MLflow 서버가 살아 있는지 주소로 직접 물어보십시오. (requests.get 으로 http://127.0.0.1:5000/health)
import requests
r = requests.get("http://127.0.0.1:5000/health")
print(r.status_code, r.text)




# %% [02-3] MLflow 서버에 들어 있는 실험 묶음(experiment)을 전부 찍으십시오. (mlflow.search_experiments)
for e in mlflow.search_experiments():
    print(e.experiment_id, e.name, e.artifact_location)




# %% [02-4] 파트 1 이 넘긴 파일 세 개와 이번에 받은 이미지 모델 파일이 있는지 확인하십시오.
need = ["models/fraud_rf.joblib", "models/fraud_rf_meta.json", "data/sample_tx.json",
        "models/resnet18-v1-7.onnx", "data/imagenet_labels.txt"]
for f in need:
    print(("있음 " if os.path.exists(f) else "없음 ") + f)
print("사진:", sorted(os.listdir("data/images")))


# %% [02-5] 일부러 틀려 보십시오. 주소를 5001 번(아무도 없는 문)으로 바꿔 실험 묶음을 만들어 보십시오. 그리고 5000 번으로 되돌리십시오.
