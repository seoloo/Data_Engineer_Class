# ==============================================================================
#  STEP 05  정확도의 함정: 아무것도 하지 않는 모델도 99.8%
#  C:\mlcamp\lab\s05_metrics.py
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

from sklearn.tree import DecisionTreeClassifier
tree = DecisionTreeClassifier(max_depth=5, random_state=42).fit(X_train, y_train)
pred_tree = tree.predict(X_test)                 # STEP 04 의 첫 모델과 같은 답안지


# %% [05-1] 무조건 가장 많은 답(정상)만 쓰는 모델 DummyClassifier(strategy="most_frequent") 를 공부시키고, 정확도를 재십시오.





# %% [05-2] 게으른 모델과 결정 나무가 각각 "사기" 라고 답한 건수를 세십시오.





# %% [05-3] 결정 나무의 혼동 행렬을 찍으십시오. (confusion_matrix(진짜, 예측). 순서에 주의합니다)





# %% [05-4] 게으른 모델의 혼동 행렬도 찍으십시오.





# %% [05-5] 결정 나무의 혼동 행렬 네 칸을 tn, fp, fn, tp 네 변수로 꺼내 한국어 이름과 함께 찍으십시오. (cm.ravel())





# %% [05-6] 재현율을 손으로(tp ÷ (tp + fn)) 계산하고, recall_score 와 같은지 보십시오.





# %% [05-7] 정밀도를 손으로(tp ÷ (tp + fp)) 계산하고, precision_score 와 같은지 보십시오.





# %% [05-8] F1 을 구하십시오. 그리고 게으른 모델의 재현율 · F1 도 구하십시오. (게으른 모델의 정밀도는 0 ÷ 0 이라 zero_division=0 을 붙입니다)





# %% [05-8 바꿔 보기 ①] 게으른 모델의 정밀도를 zero_division 없이 구해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [05-9] classification_report 로 한 번에 보십시오. target_names 로 0 · 1 에 이름을 붙이십시오.





# %% [05-10] 결정 나무가 놓친 사기(진짜 1 · 예측 0)의 결제 금액 합계와, 잡은 사기의 금액 합계를 구하십시오.
