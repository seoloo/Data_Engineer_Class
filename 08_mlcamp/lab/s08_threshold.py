# ==============================================================================
#  STEP 08  확률과 기준선: 몇 % 부터 사기라고 할까
#  C:\mlcamp\lab\s08_threshold.py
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

from sklearn.ensemble import RandomForestClassifier
rf = RandomForestClassifier(n_estimators=100, n_jobs=-1, random_state=42)
rf.fit(X_train, y_train)                         # STEP 07 의 모델 (30초 ~ 1분 30초)
print("rf 학습 끝")


# %% [08-1] 시험지 앞 다섯 건의 predict_proba 를 찍고, 사기일 확률(두 번째 칸)만 proba 라는 이름으로 꺼내 두십시오.





# %% [08-2] 진짜 사기 98건과 진짜 정상 거래의 사기 확률 평균 · 가운데 값을 비교하십시오.





# %% [08-3] 기준선 0.5 로 직접 0 · 1 을 만들고(proba >= 0.5), rf.predict 와 완전히 같은지 확인하십시오.





# %% [08-4] 기준선을 0.3 으로 내려 혼동 행렬 · 재현율 · 정밀도를 0.5 일 때와 비교하십시오.





# %% [08-5] 기준선을 0.1 부터 0.9 까지 0.1 씩 바꾸며 잡음 · 괜히 막음 · 놓침 · 재현율 · 정밀도를 한 표로 만드십시오.





# %% [08-6] 진짜 사기와 진짜 정상의 사기 확률을 겹친 히스토그램으로 그리십시오. 정상 거래가 너무 많으니 세로축을 로그(log=True)로.





# %% [08-7] 기준선과 상관없이 "사기를 얼마나 위쪽 순위에 올렸나" 를 재는 평균 정밀도(average_precision_score)를 구하십시오. 넣는 것은 0 · 1 이 아니라
#    확률입니다.





# %% [08-7 바꿔 보기 ①] 확률 대신 0 · 1 답(rf.predict)을 넣어 AP 를 구해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [08-8] 정밀도-재현율 곡선을 그리십시오. (PrecisionRecallDisplay.from_predictions)





# %% [08-9] 드문 쪽(사기)에 가중치를 더 주는 class_weight="balanced" 로 랜덤 포레스트를 하나 더 만들어 재현율 · 정밀도를 rf 와 비교하십시오. (학습 1분 안팎)
