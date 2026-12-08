# ==============================================================================
#  파트 2 · STEP 11  사전 학습 이미지 모델 — ONNX ResNet18 로 사진 맞히기
#  C:\mlcamp\lab\p2_s11_vision.py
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

from PIL import Image
import onnxruntime as ort
IMG = "data/images"
with open("data/imagenet_labels.txt", encoding="utf-8") as f:
    LABELS = [line.strip().split(" ", 1)[1] for line in f]      # "n02111889 Samoyed, Samoyede" → 이름만
print("이름표", len(LABELS), "개 · 사진", sorted(os.listdir(IMG)))


# %% [11-1] data\images\dog.jpg 를 PIL 로 열어 크기 · 색 방식을 찍고, 그림으로 보십시오.





# %% [11-2] 짧은 쪽을 256 으로 줄이고(비율 유지) 가운데 224 × 224 를 잘라 내는 함수 resize_crop(img) 를 만들어 dog.jpg 에 쓰고, 크기를 찍고 그림으로
#    보십시오.





# %% [11-3] 잘라 낸 사진을 숫자 배열로 바꾸고, 0 ~ 1 로 나눈 뒤 평균 · 퍼짐으로 맞추고, 모양을 (1, 3, 224, 224) 로 바꾸는 함수 to_tensor(img) 를
#    만드십시오. 결과의 모양 · 자료형 · 첫 색 판의 평균을 찍으십시오.





# %% [11-4] ONNX 모델(models\resnet18-v1-7.onnx)로 onnxruntime 세션을 만들고, 입력과 출력의 이름 · 모양 · 자료형을 찍으십시오.





# %% [11-5] 세션에 x 를 넣어 점수 1,000개를 받고, softmax 로 확률로 바꾼 뒤, 가장 높은 다섯 개의 이름과 확률을 찍으십시오.





# %% [11-6] 사진 경로를 받아 top-3 를 돌려주는 함수 classify(path) 를 만들고, data\images 의 사진 다섯 장 전부에 써 보십시오.





# %% [11-7] 일부러 틀려 보십시오. OpenCV 의 cv2.imread 로 사진을 읽어(색 순서가 BGR) 그대로 PIL 사진으로 바꿔 classify 와 같은 과정을 거쳐 보십시오. 그다음
#    cv2.cvtColor 로 RGB 로 바꿔 다시 하십시오.





# %% [11-8] 일부러 틀려 보십시오. to_tensor 결과를 float64 로 바꿔(astype) 세션에 넣어 보십시오.





# %% [11-9] 한 장을 맞히는 데 걸리는 시간을 재십시오. 전처리와 모델 실행을 나눠, dog.jpg 로 20번씩 돌려 평균 ms 를 찍으십시오.





# %% [11-10] 이 이미지 모델도 MLflow 에 기록하고 등록하십시오. 실험 묶음 vision 에 run "resnet18-onnx" 를 만들어 mlflow.onnx.log_model 로
#    기록하면서 imagenet_resnet18 로 등록하고, 그 버전에 champion 별명을 붙이십시오.
