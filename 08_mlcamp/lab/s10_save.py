# ==============================================================================
#  STEP 10  모델을 파일로: 저장하고, 다시 불러, 한 건을 예측한다
#  C:\mlcamp\lab\s10_save.py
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


# %% [10-1] 09-3 에서 고른 설정(50그루 · 깊이 12)으로 최종 모델 final 을 공부시키고, 기준선 0.5 의 재현율 · 정밀도 · F1 · AP 를 metrics 사전에 담아
#    찍으십시오.





# %% [10-2] models 폴더를 만들고 final 을 models\fraud_rf.joblib 으로 저장하십시오. 파일 크기를 MB 로 찍으십시오.





# %% [10-2 바꿔 보기 ①] STEP 07 처럼 깊이 제한 없는 100그루 모델을 저장하면 몇 MB 인지 재 보십시오. (학습 1분 안팎 · 파일은 models\_big.joblib. 확인 후 지웁니다)
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [10-3] 송장 meta 를 만들어 models\fraud_rf_meta.json 으로 저장하십시오. 들어갈 것: 모델 이름 · 설정 · 기준선 · 칸 이름 목록(순서대로) · 점수 ·
#    학습 줄 수 · 만든 시각 · scikit-learn 버전.





# %% [10-4] 메모리의 final 을 지운 뒤(del), 파일에서 다시 불러 loaded 로 받고, 시험지 예측이 저장 전과 같은지 확인하십시오. 확률은 가장 크게 다른 곳의 차이를, 답(0
#    · 1)은 전부 같은지를 보십시오.





# %% [10-5] API 에 들어올 법한 거래 한 건을 사전으로 만드십시오(X_test 의 첫 사기 거래를 to_dict). 그 사전을 1줄짜리 표로 바꿔 사기 확률을 구하십시오.





# %% [10-6] 일부러 틀려 보십시오. 같은 거래의 칸 순서를 거꾸로 뒤집은 표를 넣어 보십시오.





# %% [10-7] 일부러 틀려 보십시오. Amount 칸이 빠진 거래를 넣어 보십시오. 그리고 meta 의 features 로 칸을 다시 맞추는 한 줄을 써서 고치십시오.





# %% [10-8] 파트 2 에서 API 를 시험할 거래 다섯 건(시험지의 정상 3건 + 사기 2건)을 data\sample_tx.json 으로 저장하십시오. 건마다 정답(label)과
#    거래(tx)를 나눠 담습니다.





# %% [10-9] models 폴더와 data 폴더에 무엇이 있는지 찍고, 파트 1 이 넘기는 파일 세 개가 다 있는지 확인하십시오.
