# ==============================================================================
#  STEP 09  실험 노트: 어떤 설정이 가장 좋았나
#  C:\mlcamp\lab\s09_experiments.py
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


# %% [09-1] 실험 한 번을 하는 함수 run(params) 를 만드십시오. params(사전)로 랜덤 포레스트를 만들어 공부시키고, 설정 · 걸린 시간 · 재현율 · 정밀도 · F1 · AP
#    를 사전 하나로 돌려줍니다. n_jobs=-1 · random_state=42 는 늘 붙입니다.





# %% [09-2] 나무 50그루 · 깊이 12 로 실험 한 번을 하고 결과를 찍으십시오.





# %% [09-3] 설정 세 개를 더 실험하고(100그루 · 100그루 깊이 8 · 100그루 깊이 12 + balanced), 09-2 와 합쳐 F1 이 높은 순서로 한 표를 만드십시오.





# %% [09-4] 실험 시각 칸을 붙여 logs\experiments.csv 에 덧붙여 저장하고(파일이 없을 때만 머리줄), 다시 읽어 몇 줄인지 찍으십시오.





# %% [09-5] 09-2 와 똑같은 설정으로 다시 실험해 숫자가 완전히 같은지 보십시오.





# %% [09-5 바꿔 보기 ①] run 함수 안의 random_state=42 를 빼고(None) 같은 설정으로 두 번 실험해 F1 을 비교해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [09-6] 질문에 주석으로 답하십시오. "F1 이 가장 높았던 실험의 모델 파일은 어디 있나요?" 그리고 experiments.csv 에 빠져 있는 것을 네 가지 적으십시오.
