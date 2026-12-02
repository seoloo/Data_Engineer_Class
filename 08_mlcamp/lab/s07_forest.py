# ==============================================================================
#  STEP 07  랜덤 포레스트: 나무 백 그루의 다수결
#  C:\mlcamp\lab\s07_forest.py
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


# %% [07-1] 랜덤 포레스트(n_estimators=100, n_jobs=-1, random_state=42)를 공부시키고 걸린 시간을 재십시오.





# %% [07-2] 시험지를 풀게 하고 혼동 행렬을 찍으십시오.





# %% [07-3] 점수표를 만드는 함수 score(name, pred) 를 만드십시오. 이름 · 재현율 · 정밀도 · F1 · 놓친 사기 건수를 사전으로 돌려줍니다. rf 로 시험해 보십시오.





# %% [07-4] 결정 나무(max_depth=5)와 로지스틱 회귀 파이프라인을 다시 만들어 공부시키고, 세 모델의 점수표를 한 표(DataFrame)로 보십시오.





# %% [07-5] rf 안에 나무가 몇 그루인지, 첫 번째 나무의 깊이(질문 단계 수)는 몇인지 찍으십시오. (rf.estimators_ · get_depth())





# %% [07-6] rf 가 중요하게 본 칸 열 개를 순서대로 찍으십시오. (feature_importances_ 를 칸 이름이 붙은 Series 로)





# %% [07-7] 중요한 칸 열 개를 가로 막대그래프로 그리십시오. 가장 중요한 칸이 맨 위에 오게.





# %% [07-8] 나무를 10그루만 키운 rf10 을 만들어 시간과 점수를 07-1 · 07-3 과 비교하십시오.
