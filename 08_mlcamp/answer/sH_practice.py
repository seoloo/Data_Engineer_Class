# ==============================================================================
#  마무리  혼자 푸는 여덟 문제
#  C:\mlcamp\answer\sH_practice.py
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

import json, joblib
loaded = joblib.load("models/fraud_rf.joblib")            # STEP 10 에서 저장한 모델
with open("models/fraud_rf_meta.json", encoding="utf-8") as f:
    meta = json.load(f)
print("모델:", meta["name"], meta["params"], "· 기준선", meta["threshold"])
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# 모델: fraud_rf {'n_estimators': 50, 'max_depth': 12} · 기준선 0.5


# %% [H-1] (STEP 03) 결제 금액(Amount)이 0 인 거래가 정상 · 사기에 각각 몇 건인지 세십시오.
print(df[df["Amount"] == 0].groupby("Class").size())
# ── 결과 ──
# Class
# 0    1798
# 1      27
# dtype: int64
# → 사기에도 0원 결제가 있습니다. 카드가 쓰이는지 확인해 보는 결제입니다(03-9).


# %% [H-2] (STEP 10) 불러온 모델 loaded 로 시험지를 풀고 재현율 · 정밀도를 구해, meta 에 적힌 점수와 같은지 비교하십시오.
from sklearn.metrics import recall_score, precision_score
proba = loaded.predict_proba(X_test)[:, 1]
pred = (proba >= meta["threshold"]).astype(int)
print("지금:", round(recall_score(y_test, pred), 4), round(precision_score(y_test, pred), 4))
print("송장:", meta["metrics"]["recall"], meta["metrics"]["precision"])
# ── 결과 ──
# 지금: 0.8265 0.931
# 송장: 0.8265 0.931
# → 같아야 합니다. 데이터, 나누기, 모델 파일이 모두 같기 때문입니다. 다르면 [준비] 의 나누기가 STEP 10 과 다르거나, 모델 파일을 다른 설정으로 덮어쓴 것입니다.


# %% [H-3] (STEP 08) 기준선을 0.4 로 바꿨을 때 놓침 · 괜히 막음 건수를 구하십시오.
from sklearn.metrics import confusion_matrix
tn, fp, fn, tp = confusion_matrix(y_test, (proba >= 0.4).astype(int)).ravel()
print("놓침:", fn, "· 괜히 막음:", fp)
# ── 결과 ──
# 놓침: 14 · 괜히 막음: 7
# → 모델 파일은 그대로 두고 기준선만 바꿨습니다. 파트 2 에서 이 값을 API 설정으로 꺼냅니다.


# %% [H-4] (STEP 08) 재현율이 0.85 이상이 되는 기준선 중 가장 높은 것을 0.05 간격으로 찾고, 그때의 정밀도를 구하십시오.
best = None
for th in np.round(np.arange(0.95, 0.0, -0.05), 2):
    p = (proba >= th).astype(int)
    if recall_score(y_test, p) >= 0.85:
        best = th
        break
p = (proba >= best).astype(int)
print("기준선", best, "· 재현율", round(recall_score(y_test, p), 4), "· 정밀도", round(precision_score(y_test, p), 4))
# ── 결과 ──
# 기준선 0.4 · 재현율 0.8571 · 정밀도 0.9231
# → "사기는 85% 이상 잡아야 한다" 는 업무 요구를 기준선으로 바꾸는 방법입니다. 높은 기준선부터 내려오다가 처음 조건을 만족하는 곳에서 멈춥니다.


# %% [H-5] (STEP 10) data\sample_tx.json 을 읽어 다섯 건의 사기 확률을 구하고, 정답과 나란히 찍으십시오.
with open("data/sample_tx.json", encoding="utf-8") as f:
    samples = json.load(f)
for s in samples:
    p1 = loaded.predict_proba(pd.DataFrame([s["tx"]])[meta["features"]])[0, 1]
    print("정답", s["label"], "→ 확률", round(p1, 3))
# ── 결과 ──
# 정답 0 → 확률 0.0
# 정답 0 → 확률 0.0
# 정답 0 → 확률 0.001
# 정답 1 → 확률 1.0
# 정답 1 → 확률 1.0
# → [meta["features"]] 로 칸 순서를 송장대로 맞춘 뒤 넣었습니다. 파트 2 의 API 도 같은 일을 합니다.


# %% [H-6] (파트 3 예고) 첫날(Time < 86,400초)과 둘째 날의 거래 수 · 사기 수 · 사기 비율을 한 표로 보십시오.
day = np.where(df["Time"] < 86400, "첫날", "둘째 날")
df.groupby(day)["Class"].agg(["count", "sum", "mean"]).rename(columns={"count": "거래", "sum": "사기", "mean": "사기 비율"})
# ── 결과 ──
#           거래   사기     사기 비율
# 둘째 날  140021  211  0.001507
# 첫날    144786  281  0.001941
# → 이틀의 거래 수와 사기 비율이 다릅니다. 서비스 중인 모델에 들어오는 데이터는 날마다 조금씩 달라집니다.


# %% [H-7] (파트 3 예고) 시험지를 첫날 거래와 둘째 날 거래로 나눠, 같은 모델의 재현율 · 정밀도를 따로 구하십시오.
for name, mask in [("첫날", X_test["Time"] < 86400), ("둘째 날", X_test["Time"] >= 86400)]:
    p = (loaded.predict_proba(X_test[mask])[:, 1] >= 0.5).astype(int)
    print(name, "사기", int(y_test[mask].sum()), "건 · 재현율", round(recall_score(y_test[mask], p), 4),
          "· 정밀도", round(precision_score(y_test[mask], p), 4))
# ── 결과 ──
# 첫날 사기 65 건 · 재현율 0.8308 · 정밀도 0.9474
# 둘째 날 사기 33 건 · 재현율 0.8182 · 정밀도 0.9
# → 같은 모델인데 날에 따라 점수가 다릅니다. 모델은 그대로여도 들어오는 데이터가 달라지면 성능이 바뀝니다. 파트 3 에서 이 변화를 Evidently 로 알아채고, Airflow 로
#   모델을 자동으로 다시 학습시킵니다.


# %% [H-8] (STEP 11 · 12) Store Sales 에서 GROCERY I 상품군만 골라 하루 매출을 만들고(빠진 날 0), 2017-07-01 이후 46일에 대한 "일주일 전
#    그대로" 기준선 MAE 를 구하십시오.
from sklearn.metrics import mean_absolute_error
s = pd.read_csv("data/store-sales/train.csv", parse_dates=["date"])
g = s[s["family"] == "GROCERY I"].groupby("date")["sales"].sum().asfreq("D", fill_value=0).to_frame()
g["lag7"] = g["sales"].shift(7)
t = g[g.index >= "2017-07-01"]
print(len(t), "일 · 기준선 MAE:", round(mean_absolute_error(t["sales"], t["lag7"])))
# ── 결과 ──
# 46 일 · 기준선 MAE: 33468
# → 읽기, 고르기, 묶기, 빈 날 채우기, lag, 날짜로 자르기, 채점의 순서를 혼자 한 번에 썼다면 3부를 익힌 것입니다.
