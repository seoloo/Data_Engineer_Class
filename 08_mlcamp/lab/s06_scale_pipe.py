# ==============================================================================
#  STEP 06  칸마다 단위가 다르다: 스케일과 로지스틱 회귀 · 파이프라인
#  C:\mlcamp\lab\s06_scale_pipe.py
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


# %% [06-1] X_train 의 Time · V1 · V14 · Amount 네 칸만 골라 평균과 표준편차(std)를 보십시오.





# %% [06-2] 스케일 없이 로지스틱 회귀(max_iter=1000)를 공부시키고, 재현율과 정밀도를 재십시오.





# %% [06-3] StandardScaler 를 X_train 으로만 fit 하고, X_train · X_test 를 둘 다 transform 하십시오. 바뀐 X_train 의 앞 네 칸 평균 ·
#    표준편차를 보십시오.





# %% [06-4] 스케일한 데이터로 로지스틱 회귀를 다시 공부시키고, 재현율과 정밀도를 06-2 와 비교하십시오.





# %% [06-5] 일부러 틀려 보십시오. 스케일한 데이터로 공부한 lr 에 스케일하지 않은 X_test 를 넣고 사기라고 한 건수를 세십시오.





# %% [06-6] make_pipeline 으로 스케일러와 로지스틱 회귀를 묶고, 원래 X_train · X_test 로 바로 fit · predict 하십시오. 재현율이 06-4 와 같은지
#    보십시오.





# %% [06-7] 파이프라인 안의 두 칸을 꺼내 보십시오. 스케일러가 기억하는 Amount 의 평균과, 로지스틱 회귀의 가중치가 가장 큰(절댓값) 칸 다섯 개.
