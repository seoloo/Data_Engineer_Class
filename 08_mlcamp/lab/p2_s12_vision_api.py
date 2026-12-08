# ==============================================================================
#  파트 2 · STEP 12  이미지 예측 API — 같은 앱, 주소 하나 더
#  C:\mlcamp\lab\p2_s12_vision_api.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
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

import requests
API = "http://127.0.0.1:8000"
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)
print("API 주소:", API, "· 시험용 거래", len(samples), "건")

IMG = "data/images"


# %% [12-1] serving\vision.py 에 STEP 11 의 전처리 · top-k 함수를 옮기고, serving\app.py 에 이미지 모델 불러오기와 /predict/image 를
#    더하십시오. 저장 후 셀에서 /health 를 부르십시오.
#    ▶ 편집기: serving\vision.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)





# %% [12-2] dog.jpg 를 /predict/image 로 올리고 답을 찍으십시오. (files={"file": (이름, 열어 둔 파일, "image/jpeg")})





# %% [12-3] 사진 다섯 장을 차례로 올려 1위 이름 · 확률 · 걸린 ms 를 한 줄씩 찍으십시오.





# %% [12-4] 일부러 틀려 보십시오. 사진이 아닌 파일(requirements_p2.txt)을 /predict/image 로 올려 보십시오. 그리고 파일 없이 보내 보십시오.





# %% [12-5] 같은 서버의 카드 사기 쪽도 그대로 되는지, 시험용 거래 5건을 /predict/batch 로 보내 확인하십시오.





# %% [12-6] 브라우저에서 시험하십시오. localhost:8000/docs → POST /predict/image → Try it out → Choose File 로 사진을 고르고 →
#    Execute.
#    ▶ 브라우저에서 합니다 (코드 없음)
