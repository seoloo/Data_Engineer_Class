# ==============================================================================
#  마무리  혼자 푸는 여덟 문제
#  C:\mlcamp\lab\sH_practice.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  문제 아래 빈 줄에 직접 치십시오. 복사·붙여넣기 하지 않습니다.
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


# %% [H-1] (STEP 03) 결제 금액(Amount)이 0 인 거래가 정상 · 사기에 각각 몇 건인지 세십시오.





# %% [H-2] (STEP 10) 불러온 모델 loaded 로 시험지를 풀고 재현율 · 정밀도를 구해, meta 에 적힌 점수와 같은지 비교하십시오.





# %% [H-3] (STEP 08) 기준선을 0.4 로 바꿨을 때 놓침 · 괜히 막음 건수를 구하십시오.





# %% [H-4] (STEP 08) 재현율이 0.85 이상이 되는 기준선 중 가장 높은 것을 0.05 간격으로 찾고, 그때의 정밀도를 구하십시오.





# %% [H-5] (STEP 10) data\sample_tx.json 을 읽어 다섯 건의 사기 확률을 구하고, 정답과 나란히 찍으십시오.





# %% [H-6] (파트 3 예고) 첫날(Time < 86,400초)과 둘째 날의 거래 수 · 사기 수 · 사기 비율을 한 표로 보십시오.





# %% [H-7] (파트 3 예고) 시험지를 첫날 거래와 둘째 날 거래로 나눠, 같은 모델의 재현율 · 정밀도를 따로 구하십시오.





# %% [H-8] (STEP 11 · 12) Store Sales 에서 GROCERY I 상품군만 골라 하루 매출을 만들고(빠진 날 0), 2017-07-01 이후 46일에 대한 "일주일 전
#    그대로" 기준선 MAE 를 구하십시오.
