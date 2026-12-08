# -*- coding: utf-8 -*-
"""파트 2 STEP 11 · 12 에서 쓸 이미지 모델 · 이름표 · 사진을 받습니다.
C:\mlcamp 에서:  .\.venv\Scripts\python.exe get_vision_files.py
(인터넷이 안 되면 강사가 USB 로 같은 파일을 나눠 줍니다)"""
import os
import urllib.request

FILES = {
    "models/resnet18-v1-7.onnx":
        "https://media.githubusercontent.com/media/onnx/models/main/validated/vision/classification/resnet/model/resnet18-v1-7.onnx",
    "data/imagenet_labels.txt":
        "https://raw.githubusercontent.com/onnx/models/main/validated/vision/classification/synset.txt",
    "data/images/dog.jpg": "https://raw.githubusercontent.com/pytorch/hub/master/images/dog.jpg",
    "data/images/baboon.jpg": "https://raw.githubusercontent.com/opencv/opencv/master/samples/data/baboon.jpg",
    "data/images/orange.jpg": "https://raw.githubusercontent.com/opencv/opencv/master/samples/data/orange.jpg",
    "data/images/fruits.jpg": "https://raw.githubusercontent.com/opencv/opencv/master/samples/data/fruits.jpg",
    "data/images/apple.jpg": "https://raw.githubusercontent.com/opencv/opencv/master/samples/data/apple.jpg",
}

os.chdir(os.path.dirname(os.path.abspath(__file__)))
for path, url in FILES.items():
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if os.path.exists(path) and os.path.getsize(path) > 0:
        print("있음", path)
        continue
    urllib.request.urlretrieve(url, path)
    print("받음", path, os.path.getsize(path), "바이트")
print(len(FILES), "개 끝")
