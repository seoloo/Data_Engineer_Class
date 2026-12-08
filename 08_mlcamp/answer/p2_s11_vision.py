# ==============================================================================
#  파트 2 · STEP 11  사전 학습 이미지 모델 — ONNX ResNet18 로 사진 맞히기
#  C:\mlcamp\answer\p2_s11_vision.py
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

from PIL import Image
import onnxruntime as ort
IMG = "data/images"
with open("data/imagenet_labels.txt", encoding="utf-8") as f:
    LABELS = [line.strip().split(" ", 1)[1] for line in f]      # "n02111889 Samoyed, Samoyede" → 이름만
print("이름표", len(LABELS), "개 · 사진", sorted(os.listdir(IMG)))
# ── 결과 ──
# MLflow 서버: http://127.0.0.1:5000
# 이름표 1000 개 · 사진 ['apple.jpg', 'baboon.jpg', 'dog.jpg', 'fruits.jpg', 'orange.jpg']


# %% [11-1] data\images\dog.jpg 를 PIL 로 열어 크기 · 색 방식을 찍고, 그림으로 보십시오.
img = Image.open(f"{IMG}/dog.jpg")
print(img.size, img.mode)
plt.imshow(img); plt.axis("off"); plt.title("dog.jpg")
plt.show()
# ── 결과 ──
# (1546, 1213) RGB
# (그래프가 Interactive 창에 뜹니다)
# → (1546, 1213) RGB — 가로 1546 · 세로 1213. PIL 은 (가로, 세로) 순서로 말합니다. 뒤에 나올 numpy 는 (세로, 가로) 순서입니다 — 헷갈리기
#   쉬운 자리입니다.


# %% [11-2] 짧은 쪽을 256 으로 줄이고(비율 유지) 가운데 224 × 224 를 잘라 내는 함수 resize_crop(img) 를 만들어 dog.jpg 에 쓰고, 크기를 찍고 그림으로
#    보십시오.
def resize_crop(img):
    w, h = img.size
    r = 256 / min(w, h)
    img = img.resize((round(w * r), round(h * r)), Image.BILINEAR)
    w, h = img.size
    left, top = (w - 224) // 2, (h - 224) // 2
    return img.crop((left, top, left + 224, top + 224))

small = resize_crop(img.convert("RGB"))
print(small.size)
plt.imshow(small); plt.axis("off"); plt.title("256 으로 줄이고 가운데 224")
plt.show()
# ── 결과 ──
# (224, 224)
# (그래프가 Interactive 창에 뜹니다)
# → (224, 224). 개 얼굴이 가운데에 남았습니다. 가운데를 자르기 때문에 사진 가장자리에 있는 물건은 잘려 나갈 수 있습니다 — 이미지 모델이 틀리는 흔한 이유 하나입니다.


# %% [11-3] 잘라 낸 사진을 숫자 배열로 바꾸고, 0 ~ 1 로 나눈 뒤 평균 · 퍼짐으로 맞추고, 모양을 (1, 3, 224, 224) 로 바꾸는 함수 to_tensor(img) 를
#    만드십시오. 결과의 모양 · 자료형 · 첫 색 판의 평균을 찍으십시오.
MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)

def to_tensor(img):
    x = (np.asarray(img, dtype=np.float32) / 255 - MEAN) / STD     # (224, 224, 3)
    return x.transpose(2, 0, 1)[None]                              # (1, 3, 224, 224)

x = to_tensor(small)
print(np.asarray(small).shape, "→", x.shape, x.dtype)
print("빨강 판 평균:", round(float(x[0, 0].mean()), 3))
# ── 결과 ──
# (224, 224, 3) → (1, 3, 224, 224) float32
# 빨강 판 평균: 0.138
# → (224, 224, 3) → (1, 3, 224, 224) float32. MEAN 이 세 칸짜리라 numpy 가 색마다 알아서 빼 줍니다(파트 1 의 브로드캐스팅). 빨강 판
#   평균 0.138 — ImageNet 평균으로 맞췄으니 0 근처이고, 흰 개라 조금 밝은 쪽(+)입니다.


# %% [11-4] ONNX 모델(models\resnet18-v1-7.onnx)로 onnxruntime 세션을 만들고, 입력과 출력의 이름 · 모양 · 자료형을 찍으십시오.
sess = ort.InferenceSession("models/resnet18-v1-7.onnx")
for i in sess.get_inputs():
    print("입력:", i.name, i.shape, i.type)
for o in sess.get_outputs():
    print("출력:", o.name, o.shape)
# ── 결과 ──
# 입력: data ['N', 3, 224, 224] tensor(float)
# 출력: resnetv15_dense0_fwd ['N', 1000]
# → 입력 data · ['N', 3, 224, 224] · tensor(float), 출력 1,000칸. N 은 "몇 장이든" 입니다. 남의 모델을 받으면 코드를 쓰기 전에 이 두
#   줄부터 찍어 봅니다 — 무엇을 어떤 모양으로 넣어야 하는지 모델이 직접 알려 줍니다.


# %% [11-5] 세션에 x 를 넣어 점수 1,000개를 받고, softmax 로 확률로 바꾼 뒤, 가장 높은 다섯 개의 이름과 확률을 찍으십시오.
logits = sess.run(None, {"data": x})[0][0]           # (1000,)
p = np.exp(logits - logits.max())
p = p / p.sum()
for i in p.argsort()[::-1][:5]:
    print(f"{p[i]:.3f}  {LABELS[i]}")
# ── 결과 ──
# 0.891  Samoyed, Samoyede
# 0.020  Arctic fox, white fox, Alopex lagopus
# 0.017  Pomeranian
# 0.014  Great Pyrenees
# 0.009  white wolf, Arctic wolf, Canis lupus tundrarum
# → Samoyed(사모예드) 0.891. 흰 개의 품종까지 맞혔습니다. softmax 는 "점수들을 합이 1 인 확률로" 바꾸는 식이고, logits.max() 를 먼저 빼는 것은
#   너무 큰 수로 넘치지 않게 하는 요령입니다. 2위 · 3위도 비슷한 흰 동물입니다.


# %% [11-6] 사진 경로를 받아 top-3 를 돌려주는 함수 classify(path) 를 만들고, data\images 의 사진 다섯 장 전부에 써 보십시오.
def classify(path, k=3):
    x = to_tensor(resize_crop(Image.open(path).convert("RGB")))
    z = sess.run(None, {"data": x})[0][0]
    p = np.exp(z - z.max()); p = p / p.sum()
    return [(LABELS[i].split(",")[0], round(float(p[i]), 3)) for i in p.argsort()[::-1][:k]]

for f in sorted(os.listdir(IMG)):
    print(f"{f:11s}", classify(f"{IMG}/{f}"))
# ── 결과 ──
# apple.jpg   [('Granny Smith', 0.455), ('pomegranate', 0.084), ('orange', 0.049)]
# baboon.jpg  [('baboon', 0.755), ('guenon', 0.142), ('patas', 0.058)]
# dog.jpg     [('Samoyed', 0.891), ('Arctic fox', 0.02), ('Pomeranian', 0.017)]
# fruits.jpg  [('lemon', 0.57), ('orange', 0.418), ('fig', 0.003)]
# orange.jpg  [('lemon', 0.77), ('orange', 0.136), ('banana', 0.011)]
# → baboon 은 baboon, dog 는 Samoyed 로 맞혔지만 orange.jpg 는 lemon(0.77)으로, fruits.jpg 도 lemon 이 1위입니다. 사전 학습
#   모델도 틀립니다. 오렌지가 덜 익어 노랗게 찍혔거나, 잘린 가운데에 무엇이 남았는지에 따라 달라집니다. "남의 모델은 우리 사진으로 다시 재 보고 쓴다" — 파트 1 의
#   class_weight 와 같은 교훈입니다.


# %% [11-7] 일부러 틀려 보십시오. OpenCV 의 cv2.imread 로 사진을 읽어(색 순서가 BGR) 그대로 PIL 사진으로 바꿔 classify 와 같은 과정을 거쳐 보십시오. 그다음
#    cv2.cvtColor 로 RGB 로 바꿔 다시 하십시오.
import cv2
def classify_cv(path, fix):
    arr = cv2.imread(path)                                   # 파랑 · 초록 · 빨강 순서
    if fix:
        arr = cv2.cvtColor(arr, cv2.COLOR_BGR2RGB)
    x = to_tensor(resize_crop(Image.fromarray(arr)))
    z = sess.run(None, {"data": x})[0][0]
    p = np.exp(z - z.max()); p = p / p.sum()
    i = p.argmax()
    return LABELS[i].split(",")[0], round(float(p[i]), 3)

for f in ["orange.jpg", "apple.jpg", "fruits.jpg"]:
    print(f"{f:11s} BGR 그대로 {classify_cv(f'{IMG}/{f}', False)}  →  RGB 로 {classify_cv(f'{IMG}/{f}', True)}")
# ── 결과 ──
# orange.jpg  BGR 그대로 ('croquet ball', 0.106)  →  RGB 로 ('lemon', 0.77)
# apple.jpg   BGR 그대로 ('pick', 0.265)  →  RGB 로 ('Granny Smith', 0.455)
# fruits.jpg  BGR 그대로 ('shower cap', 0.609)  →  RGB 로 ('lemon', 0.57)
# → BGR 그대로 넣으면 오렌지가 croquet ball, 사과가 pick(기타 피크), 과일 접시가 shower cap 이 됩니다. 오류는 하나도 안 납니다. 빨강과 파랑이 뒤바뀐
#   사진을 보고 있으니 당연합니다. OpenCV 는 역사적인 이유로 BGR 순서를 씁니다. 이미지 모델의 조용한 함정 1순위 — 파트 1 STEP 06-5 와 같은 종류입니다.


# %% [11-8] 일부러 틀려 보십시오. to_tensor 결과를 float64 로 바꿔(astype) 세션에 넣어 보십시오.
try:
    sess.run(None, {"data": x.astype(np.float64)})
except Exception as e:
    print(type(e).__name__, ":", str(e)[:160])
# ── 결과 ──
# InvalidArgument : [ONNXRuntimeError] : 2 : INVALID_ARGUMENT : Unexpected input data type. Actual: (tensor(double)) , expected: (tensor(float))
# → InvalidArgument — Unexpected input data type. Actual: (tensor(double)), expected: (tensor(float)).
#   numpy 는 기본이 float64 라서 dtype=np.float32 를 빼먹으면 이 오류가 납니다. 이번에는 고맙게도 오류가 납니다 — 11-7 과 달리.


# %% [11-9] 한 장을 맞히는 데 걸리는 시간을 재십시오. 전처리와 모델 실행을 나눠, dog.jpg 로 20번씩 돌려 평균 ms 를 찍으십시오.
import time
t0 = time.time()
for _ in range(20):
    xx = to_tensor(resize_crop(Image.open(f"{IMG}/dog.jpg").convert("RGB")))
prep_ms = (time.time() - t0) / 20 * 1000
t0 = time.time()
for _ in range(20):
    sess.run(None, {"data": xx})
run_ms = (time.time() - t0) / 20 * 1000
print(f"전처리 {prep_ms:.1f} ms · 모델 {run_ms:.1f} ms (CPU)")
# ── 결과 ──
# 전처리 21.6 ms · 모델 16.6 ms (CPU)
# → 모델이 20 ms 안팎, 전처리도 그만큼 듭니다(1546 × 1213 사진을 줄이는 시간). GPU 가 없는 노트북 CPU 에서도 한 장에 수십 ms — 사전 학습 모델 +
#   ONNX 의 장점입니다. 서비스가 느리면 모델만 의심하지 말고 전처리부터 재 봅니다.


# %% [11-10] 이 이미지 모델도 MLflow 에 기록하고 등록하십시오. 실험 묶음 vision 에 run "resnet18-onnx" 를 만들어 mlflow.onnx.log_model 로
#    기록하면서 imagenet_resnet18 로 등록하고, 그 버전에 champion 별명을 붙이십시오.
import onnx
mlflow.set_experiment("vision")
with mlflow.start_run(run_name="resnet18-onnx"):
    mlflow.log_params({"source": "onnx/models resnet18-v1-7", "input": "1x3x224x224", "labels": 1000})
    info = mlflow.onnx.log_model(onnx.load("models/resnet18-v1-7.onnx"), name="model",
                                 registered_model_name="imagenet_resnet18")
c = mlflow.MlflowClient()
c.set_registered_model_alias("imagenet_resnet18", "champion", info.registered_model_version)
print("등록:", "imagenet_resnet18 버전", info.registered_model_version, "·", c.get_registered_model("imagenet_resnet18").aliases)
# ── 결과 ──
# 🏃 View run resnet18-onnx at: http://127.0.0.1:5000/#/experiments/3/runs/28c6ffe0cffd46a3a2cd14301006f015
# 🧪 View experiment at: http://127.0.0.1:5000/#/experiments/3
# 등록: imagenet_resnet18 버전 1 · {'champion': '1'}
# Successfully registered model 'imagenet_resnet18'.
# Created version '1' of model 'imagenet_resnet18'.
# → 카드 사기 모델과 똑같은 틀입니다 — 실험 묶음 · run · log_model · 등록 · 별명. 다른 것은 mlflow.sklearn 대신 mlflow.onnx 라는
#   것뿐입니다. 브라우저 Model registry 에 fraud_rf 와 imagenet_resnet18 이 나란히 섭니다. 44MB 를 서버로 보내느라 몇 초 걸립니다.
