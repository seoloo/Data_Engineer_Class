# ==============================================================================
#  파트 2 · STEP 12  이미지 예측 API — 같은 앱, 주소 하나 더
#  C:\mlcamp\answer\p2_s12_vision_api.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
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

import requests
API = "http://127.0.0.1:8000"
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)
print("API 주소:", API, "· 시험용 거래", len(samples), "건")

IMG = "data/images"
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# API 주소: http://127.0.0.1:8000 · 시험용 거래 5 건


# %% [12-1] serving\vision.py 에 STEP 11 의 전처리 · top-k 함수를 옮기고, serving\app.py 에 이미지 모델 불러오기와 /predict/image 를
#    더하십시오. 저장 후 셀에서 /health 를 부르십시오.
#    ▶ 편집기: serving\vision.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print(requests.get(f"{API}/health").json())
# ── 결과 ──
# {'status': 'ok', 'model': 'fraud_rf', 'version': '1', 'threshold': 0.5, 'vision': 'imagenet_resnet18@champion'}
# → vision 칸에 imagenet_resnet18@champion. 서버 하나가 모델 두 개를 메모리에 올려 두고 주소 둘로 나눠 답합니다. 카드 사기 쪽 /predict ·
#   /predict/batch · /reload 는 그대로입니다.


# %% [12-2] dog.jpg 를 /predict/image 로 올리고 답을 찍으십시오. (files={"file": (이름, 열어 둔 파일, "image/jpeg")})
with open(f"{IMG}/dog.jpg", "rb") as f:
    r = requests.post(f"{API}/predict/image", files={"file": ("dog.jpg", f, "image/jpeg")})
print(r.status_code)
print(json.dumps(r.json(), ensure_ascii=False, indent=1))
# ── 결과 ──
# 200
# {
#  "file": "dog.jpg",
#  "top3": [
#   {
#    "label": "Samoyed, Samoyede",
#    "prob": 0.8911
#   },
#   {
#    "label": "Arctic fox, white fox, Alopex lagopus",
#    "prob": 0.0202
#   },
#   {
#    "label": "Pomeranian",
#    "prob": 0.0166
#   }
#  ],
#  "ms": 53.5
# }
# → STEP 11-5 와 같은 Samoyed 0.891. 파일은 "rb"(바이트로 읽기)로 열어 보냅니다. with 블록이 끝나면 파일이 닫힙니다 — 열어 둔 채로 두면 윈도에서 그
#   사진을 지우거나 옮길 수 없습니다.


# %% [12-3] 사진 다섯 장을 차례로 올려 1위 이름 · 확률 · 걸린 ms 를 한 줄씩 찍으십시오.
for name in sorted(os.listdir(IMG)):
    with open(f"{IMG}/{name}", "rb") as f:
        a = requests.post(f"{API}/predict/image", files={"file": (name, f, "image/jpeg")}).json()
    print(f"{name:11s} {a['top3'][0]['label'].split(',')[0]:16s} {a['top3'][0]['prob']:.3f} · {a['ms']} ms")
# ── 결과 ──
# apple.jpg   Granny Smith     0.455 · 19.2 ms
# baboon.jpg  baboon           0.755 · 20.1 ms
# dog.jpg     Samoyed          0.891 · 37.8 ms
# fruits.jpg  lemon            0.570 · 19.6 ms
# orange.jpg  lemon            0.770 · 19.1 ms
# → STEP 11-6 의 셀 결과와 같은 답입니다(orange.jpg 는 여전히 lemon). 셀에서 맞던 전처리를 파일로 옮긴 뒤에도 같은 답이 나오는지 — 08-8 과 같은 첫
#   번째 검사입니다.


# %% [12-4] 일부러 틀려 보십시오. 사진이 아닌 파일(requirements_p2.txt)을 /predict/image 로 올려 보십시오. 그리고 파일 없이 보내 보십시오.
with open("requirements_p2.txt", "rb") as f:
    r = requests.post(f"{API}/predict/image", files={"file": ("requirements_p2.txt", f, "text/plain")})
print(r.status_code, r.json())
r = requests.post(f"{API}/predict/image")
print(r.status_code, [(d["loc"], d["msg"]) for d in r.json()["detail"]])
# ── 결과 ──
# 400 {'detail': '이미지 파일이 아닙니다: requirements_p2.txt'}
# 422 [(['body', 'file'], 'Field required')]
# → 글자 파일은 400 · "이미지 파일이 아닙니다" — PIL 이 열지 못하는 것(UnidentifiedImageError)을 우리가 잡아 400 으로 바꿨습니다. 파일 자체가
#   없으면 FastAPI 가 422 로 막습니다. 잡지 않았다면 500(서버 내부 오류)이 나고 터미널 ② 에 빨간 글씨가 쏟아졌을 것입니다.


# %% [12-5] 같은 서버의 카드 사기 쪽도 그대로 되는지, 시험용 거래 5건을 /predict/batch 로 보내 확인하십시오.
a = requests.post(f"{API}/predict/batch", json=[s["tx"] for s in samples]).json()
print("버전", a["model_version"], "·", [x["fraud_probability"] for x in a["results"]], "· 정답", [s["label"] for s in samples])
# ── 결과 ──
# 버전 1 · [0.0001, 0.0001, 0.0011, 1.0, 1.0] · 정답 [0, 0, 0, 1, 1]
# → 버전 1 · 0.0001 · 0.0001 · 0.0011 · 1 · 1. 주소를 더해도 원래 주소들은 그대로 — STEP 10 의 pytest 를 다시 돌려 4 passed 가
#   나오는지도 확인시키십시오.


# %% [12-6] 브라우저에서 시험하십시오. localhost:8000/docs → POST /predict/image → Try it out → Choose File 로 사진을 고르고 →
#    Execute.
#    ▶ 브라우저에서 합니다 (코드 없음)
# → 파일 받는 주소는 Swagger 화면에 "파일 고르기" 단추가 자동으로 생깁니다. 프론트엔드 개발자가 화면을 만들기 전에도 이 화면으로 API 를 시험해 볼 수 있습니다. 최종
#   프로젝트 2팀(CV 드리프트)이 이 화면을 그대로 씁니다.
