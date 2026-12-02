# ==============================================================================
#  STEP 04  머신러닝의 기본 순서: 나누기, 공부, 시험, 채점
#  C:\mlcamp\lab\s04_first_model.py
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


# %% [04-1] 정답 칸 Class 를 뺀 나머지를 X, Class 한 칸을 y 로 만들고 둘의 모양을 찍으십시오.





# %% [04-2] X 와 y 를 공부용 80% · 시험용 20% 로 나누십시오. random_state=42 로 고정하고, 네 개의 줄 수를 찍으십시오.





# %% [04-3] random_state 를 0 · 1 · 2 · 3 · 4 로 바꿔 가며 나눠 보고, 그때마다 시험지(y_test)에 사기가 몇 건 들어가는지 세십시오.





# %% [04-3 바꿔 보기 ①] 같은 반복문에 stratify=y 를 붙여 다시 세어 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [04-4] stratify=y 를 붙여 X_train · X_test · y_train · y_test 를 다시 나누고(random_state=42. 이 과목은 이제부터 이 나누기만
#    씁니다), 결정 나무(max_depth=5, random_state=42)를 공부시키십시오. 걸린 시간도 재 보십시오.





# %% [04-5] 시험지(X_test)의 답을 쓰게 하고, 앞 20개 답과 진짜 답(y_test)을 나란히 찍으십시오.





# %% [04-6] 채점하십시오. 시험 56,962문제 중 몇 %를 맞혔습니까? (accuracy_score)





# %% [04-7] 시험지의 첫 번째 거래 한 건만 골라 예측하십시오. 한 건이어도 표 모양(이중 대괄호)으로 넣습니다.





# %% [04-8] 일부러 틀려 보십시오. 대괄호를 하나만 써서 X_test.iloc[0] 을 바로 predict 에 넣어 보십시오.





# %% [04-9] 일부러 틀려 보십시오. 공부시키지 않은 새 결정 나무 new_tree 를 만들어 바로 predict 해 보십시오.
