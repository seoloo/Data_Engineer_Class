# ==============================================================================
#  STEP 10  모델을 파일로: 저장하고, 다시 불러, 한 건을 예측한다
#  C:\mlcamp\answer\s10_save.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  정답 파일입니다. 먼저 lab 파일에 혼자 써 본 다음에 여십시오.
#  '# ── 결과' 아래 주석은 작성 환경에서 실제로 실행한 출력입니다. (걸린 초는 PC 마다 다릅니다)
# ==============================================================================

# %% [준비] 실행만 하세요. 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os
os.chdir(r"C:\mlcamp")
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
plt.rcParams["font.family"] = "Malgun Gothic"      # 그래프 한글 (윈도 맑은 고딕)
plt.rcParams["axes.unicode_minus"] = False
df = pd.read_csv("data/creditcard.csv")
print("거래:", len(df), "건 · 칸:", df.shape[1], "개")

from sklearn.model_selection import train_test_split
X = df.drop(columns="Class")
y = df["Class"]
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y)
print("공부용:", len(X_train), "· 시험용:", len(X_test), "· 시험지 속 사기:", y_test.sum())
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [10-1] 09-3 에서 고른 설정(50그루 · 깊이 12)으로 최종 모델 final 을 공부시키고, 기준선 0.5 의 재현율 · 정밀도 · F1 · AP 를 metrics 사전에 담아
#    찍으십시오.
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import recall_score, precision_score, f1_score, average_precision_score
PARAMS = {"n_estimators": 50, "max_depth": 12}
THRESHOLD = 0.5
final = RandomForestClassifier(n_jobs=-1, random_state=42, **PARAMS).fit(X_train, y_train)
proba = final.predict_proba(X_test)[:, 1]
pred = (proba >= THRESHOLD).astype(int)
metrics = {"recall": round(recall_score(y_test, pred), 4),
           "precision": round(precision_score(y_test, pred), 4),
           "f1": round(f1_score(y_test, pred), 4),
           "ap": round(average_precision_score(y_test, proba), 4)}
metrics
# ── 결과 ──
# {'recall': 0.8265, 'precision': 0.931, 'f1': 0.8757, 'ap': 0.8695}
# → 09-2 와 같은 숫자입니다(같은 데이터, 같은 설정, 같은 random_state). 메타 정보의 이름은 영어로 씁니다. 파트 2 의 API 와 MLflow 가 이 이름을 그대로
#   읽습니다.


# %% [10-2] models 폴더를 만들고 final 을 models\fraud_rf.joblib 으로 저장하십시오. 파일 크기를 MB 로 찍으십시오.
import joblib
os.makedirs("models", exist_ok=True)
joblib.dump(final, "models/fraud_rf.joblib")
print(round(os.path.getsize("models/fraud_rf.joblib") / 1024 / 1024, 2), "MB")
# ── 결과 ──
# 0.61 MB
# → 0.6MB 파일 하나에 나무 50그루의 질문이 모두 들어 있습니다. 탐색기에서 C:\mlcamp\models 를 열어 파일을 직접 확인시킵니다.

# %% [10-2 바꿔 보기 ①] STEP 07 처럼 깊이 제한 없는 100그루 모델을 저장하면 몇 MB 인지 재 보십시오. (학습 1분 안팎 · 파일은 models\_big.joblib. 확인 후 지웁니다)
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
big = RandomForestClassifier(n_estimators=100, n_jobs=-1, random_state=42).fit(X_train, y_train)
joblib.dump(big, "models/_big.joblib")
print(round(os.path.getsize("models/_big.joblib") / 1024 / 1024, 2), "MB")
os.remove("models/_big.joblib")
# ── 결과 ──
# 2.52 MB
# → 바꾸면 파일이 몇 배 커집니다. 깊이 제한이 없으면 나무마다 가지가 훨씬 많기 때문입니다. 파트 4 에서 이 파일을 Docker 이미지에 넣고, 파트 5 에서 그 이미지를 여러
#   대에 띄웁니다. 점수가 같다면 작은 모델이 이미지도 작고 띄우는 시간도 짧습니다.


# %% [10-3] 송장 meta 를 만들어 models\fraud_rf_meta.json 으로 저장하십시오. 들어갈 것: 모델 이름 · 설정 · 기준선 · 칸 이름 목록(순서대로) · 점수 ·
#    학습 줄 수 · 만든 시각 · scikit-learn 버전.
import json, sklearn
from datetime import datetime
meta = {"name": "fraud_rf",
        "params": PARAMS,
        "threshold": THRESHOLD,
        "features": list(X_train.columns),
        "metrics": metrics,
        "train_rows": len(X_train),
        "trained_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "sklearn_version": sklearn.__version__}
with open("models/fraud_rf_meta.json", "w", encoding="utf-8") as f:
    json.dump(meta, f, ensure_ascii=False, indent=2)
print(len(meta["features"]), meta["features"][:3], "...", meta["features"][-2:])
# ── 결과 ──
# 30 ['Time', 'V1', 'V2'] ... ['V28', 'Amount']
# → features 는 순서까지 그대로 저장합니다. 순서가 왜 중요한지는 10-6 에서 봅니다. 메모장으로 models\fraud_rf_meta.json 을 열어 보게 합니다. 사람도
#   읽을 수 있는 파일입니다.


# %% [10-4] 메모리의 final 을 지운 뒤(del), 파일에서 다시 불러 loaded 로 받고, 시험지 예측이 저장 전과 같은지 확인하십시오. 확률은 가장 크게 다른 곳의 차이를, 답(0
#    · 1)은 전부 같은지를 보십시오.
del final
loaded = joblib.load("models/fraud_rf.joblib")
proba2 = loaded.predict_proba(X_test)[:, 1]
print("확률의 가장 큰 차이:", np.abs(proba2 - proba).max())
print("답(0 · 1)이 전부 같다:", ((proba2 >= THRESHOLD) == (proba >= THRESHOLD)).all())
print(type(loaded).__name__, loaded.n_estimators, loaded.max_depth)
# ── 결과 ──
# 확률의 가장 큰 차이: 1.3877787807814457e-17
# 답(0 · 1)이 전부 같다: True
# RandomForestClassifier 50 12
# → 답은 전부 같습니다. 확률의 차이는 0 이거나 0.0000000000000001 수준입니다. n_jobs=-1 로 여러 코어가 나무 50그루의 확률을 나눠 더하는데, 더하는 순서가
#   매번 조금씩 달라 소수점 맨 끝자리가 달라질 수 있습니다. 그래서 확률은 == 대신 차이가 아주 작은지로 비교합니다. 파트 2 의 FastAPI 는 시작할 때 이
#   joblib.load 한 줄로 모델을 메모리에 올립니다.


# %% [10-5] API 에 들어올 법한 거래 한 건을 사전으로 만드십시오(X_test 의 첫 사기 거래를 to_dict). 그 사전을 1줄짜리 표로 바꿔 사기 확률을 구하십시오.
idx = y_test[y_test == 1].index[0]
tx = X_test.loc[idx].to_dict()
print("받은 칸 수:", len(tx), "· 금액:", tx["Amount"])
one = pd.DataFrame([tx])
p = loaded.predict_proba(one)[0, 1]
print("사기 확률:", round(p, 3), "→", "막는다" if p >= THRESHOLD else "통과")
# ── 결과 ──
# 받은 칸 수: 30 · 금액: 0.01
# 사기 확률: 1.0 → 막는다
# → 웹에서 들어오는 데이터는 사전(JSON) 모양입니다. pd.DataFrame([tx]) 처럼 대괄호로 감싸 한 줄짜리 표로 만듭니다(STEP 04 의 이중 대괄호와 같습니다).
#   파트 2 의 API 안에 이 세 줄이 그대로 들어갑니다.


# %% [10-6] 일부러 틀려 보십시오. 같은 거래의 칸 순서를 거꾸로 뒤집은 표를 넣어 보십시오.
reversed_one = one[one.columns[::-1]]
loaded.predict_proba(reversed_one)
# ── 결과 ──
# (오류) ValueError: The feature names should match those that were passed during fit.
#        Feature names must be in the same order as they were in fit.
# → ValueError: The feature names should match those that were passed during fit 이 나고, 다음 줄에 Feature
#   names must be in the same order as they were in fit 이 붙습니다. 칸 이름이 같아도 순서가 다르면 거절합니다. 이 거절 덕분에 실수를
#   알아챌 수 있습니다. 칸 이름 없이 숫자 배열로 넣었다면 오류 없이 엉뚱한 확률이 나왔을 것입니다(06-5 와 같은 경우). 그래서 meta.json 에 features 순서를
#   저장했습니다.


# %% [10-7] 일부러 틀려 보십시오. Amount 칸이 빠진 거래를 넣어 보십시오. 그리고 meta 의 features 로 칸을 다시 맞추는 한 줄을 써서 고치십시오.
broken = one.drop(columns="Amount")
try:
    loaded.predict_proba(broken)
except ValueError as e:
    print("오류:", str(e).splitlines()[0])
fixed = broken.reindex(columns=meta["features"])
print("고친 뒤 빈칸:", fixed.isna().sum().sum(), "개 → 이대로는 예측 못 한다")
# ── 결과 ──
# 오류: The feature names should match those that were passed during fit.
# 고친 뒤 빈칸: 1 개 → 이대로는 예측 못 한다
# → reindex 는 칸을 meta 의 순서로 맞추고, 없는 칸은 빈칸(NaN)으로 채웁니다. 순서는 고칠 수 있지만 빠진 값을 만들어 낼 수는 없습니다. 파트 2 의 API 는 이런
#   요청을 모델에 넣기 전에 "Amount 가 빠졌다" 고 돌려보냅니다(입력 검증).


# %% [10-8] 파트 2 에서 API 를 시험할 거래 다섯 건(시험지의 정상 3건 + 사기 2건)을 data\sample_tx.json 으로 저장하십시오. 건마다 정답(label)과
#    거래(tx)를 나눠 담습니다.
picks = list(y_test[y_test == 0].index[:3]) + list(y_test[y_test == 1].index[:2])
samples = [{"label": int(y_test[i]), "tx": X_test.loc[i].to_dict()} for i in picks]
with open("data/sample_tx.json", "w", encoding="utf-8") as f:
    json.dump(samples, f, indent=2)
for s in samples:
    p = loaded.predict_proba(pd.DataFrame([s["tx"]]))[0, 1]
    print("정답", s["label"], "· 금액", s["tx"]["Amount"], "· 사기 확률", round(p, 3))
# ── 결과 ──
# 정답 0 · 금액 23.0 · 사기 확률 0.0
# 정답 0 · 금액 11.85 · 사기 확률 0.0
# 정답 0 · 금액 76.07 · 사기 확률 0.001
# 정답 1 · 금액 0.01 · 사기 확률 1.0
# 정답 1 · 금액 1.0 · 사기 확률 1.0
# → 정답을 거래와 따로 담은 까닭은 API 에는 거래만 보내고, 돌아온 답을 정답과 맞춰 보기 위해서입니다. 실제 서비스에서는 정답이 며칠 뒤에야 옵니다(손님이 사기 신고를 해야 알
#   수 있습니다). 늦게 오는 정답은 파트 3 에서 다시 다룹니다.


# %% [10-9] models 폴더와 data 폴더에 무엇이 있는지 찍고, 파트 1 이 넘기는 파일 세 개가 다 있는지 확인하십시오.
print("models:", sorted(os.listdir("models")))
need = ["models/fraud_rf.joblib", "models/fraud_rf_meta.json", "data/sample_tx.json"]
for f in need:
    print(("있음 " if os.path.exists(f) else "없음 ") + f)
# ── 결과 ──
# models: ['fraud_rf.joblib', 'fraud_rf_meta.json']
# 있음 models/fraud_rf.joblib
# 있음 models/fraud_rf_meta.json
# 있음 data/sample_tx.json
# → 세 개가 모두 "있음" 이어야 파트 2 를 시작할 수 있습니다. 파트 2 의 [준비] 셀이 이 세 파일을 찾습니다. 빠진 학생은 answer\s10_save.py 를 처음부터
#   실행하면 만들어집니다.
