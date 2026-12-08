# C:\mlcamp\serving\vision.py — STEP 12 (STEP 11 에서 셀로 만든 전처리를 파일로 옮김)
import io
import numpy as np
from PIL import Image

MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)

with open("data/imagenet_labels.txt", encoding="utf-8") as f:
    LABELS = [line.strip().split(" ", 1)[1] for line in f]


def preprocess(img: Image.Image) -> np.ndarray:
    img = img.convert("RGB")
    w, h = img.size
    r = 256 / min(w, h)
    img = img.resize((round(w * r), round(h * r)), Image.BILINEAR)    # 짧은 쪽을 256 으로
    w, h = img.size
    left, top = (w - 224) // 2, (h - 224) // 2
    img = img.crop((left, top, left + 224, top + 224))                 # 가운데 224 × 224
    x = (np.asarray(img, dtype=np.float32) / 255 - MEAN) / STD         # 0~1 로, 평균 · 퍼짐 맞추기
    return x.transpose(2, 0, 1)[None]                                  # HWC → CHW → (1, 3, 224, 224)


def top_k(session, x, k=3):
    logits = session.run(None, {session.get_inputs()[0].name: x})[0][0]
    p = np.exp(logits - logits.max())
    p /= p.sum()
    idx = p.argsort()[::-1][:k]
    return [{"label": LABELS[i], "prob": round(float(p[i]), 4)} for i in idx]


def from_bytes(data: bytes) -> Image.Image:
    return Image.open(io.BytesIO(data))
