# ==============================================================================
#  STEP 04  머신러닝의 기본 순서: 나누기, 공부, 시험, 채점
#  C:\mlcamp\answer\s04_first_model.py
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
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개


# %% [04-1] 정답 칸 Class 를 뺀 나머지를 X, Class 한 칸을 y 로 만들고 둘의 모양을 찍으십시오.
X = df.drop(columns="Class")
y = df["Class"]
print(X.shape, y.shape)
# ── 결과 ──
# (284807, 30) (284807,)
# → (284807, 30) 과 (284807,) 입니다. y 는 칸이 하나뿐이라 모양에 숫자가 하나만 나옵니다. y 는 한 줄짜리 Series 이고, X 는
#   표(DataFrame)입니다.


# %% [04-2] X 와 y 를 공부용 80% · 시험용 20% 로 나누십시오. random_state=42 로 고정하고, 네 개의 줄 수를 찍으십시오.
from sklearn.model_selection import train_test_split
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42)
print(len(X_train), len(X_test), len(y_train), len(y_test))
# ── 결과 ──
# 227845 56962 227845 56962
# → 227,845줄과 56,962줄로 나뉩니다. 받는 순서는 X_train, X_test, y_train, y_test 입니다. 순서를 바꿔 받으면 오류 없이 엉뚱한 값이
#   들어갑니다(부록 A).


# %% [04-3] random_state 를 0 · 1 · 2 · 3 · 4 로 바꿔 가며 나눠 보고, 그때마다 시험지(y_test)에 사기가 몇 건 들어가는지 세십시오.
for rs in [0, 1, 2, 3, 4]:
    _, _, _, yt = train_test_split(X, y, test_size=0.2, random_state=rs)
    print("random_state", rs, "→ 시험지 속 사기", yt.sum(), "건")
# ── 결과 ──
# random_state 0 → 시험지 속 사기 101 건
# random_state 1 → 시험지 속 사기 87 건
# random_state 2 → 시험지 속 사기 84 건
# random_state 3 → 시험지 속 사기 100 건
# random_state 4 → 시험지 속 사기 101 건
# → 나눌 때마다 시험지 속 사기 건수가 달라집니다. 원래 비율대로라면 492 × 0.2 = 98.4건이어야 합니다. 무작위로 나누면 드문 값이 한쪽으로 쏠릴 수 있고, 그러면 시험
#   점수도 나눌 때마다 달라집니다.

# %% [04-3 바꿔 보기 ①] 같은 반복문에 stratify=y 를 붙여 다시 세어 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
for rs in [0, 1, 2, 3, 4]:
    _, _, _, yt = train_test_split(X, y, test_size=0.2, random_state=rs, stratify=y)
    print("random_state", rs, "→ 시험지 속 사기", yt.sum(), "건")
# ── 결과 ──
# random_state 0 → 시험지 속 사기 98 건
# random_state 1 → 시험지 속 사기 98 건
# random_state 2 → 시험지 속 사기 98 건
# random_state 3 → 시험지 속 사기 98 건
# random_state 4 → 시험지 속 사기 98 건
# → 바꾸면 다섯 번 모두 98건이 나옵니다. stratify=y 는 y 의 비율을 양쪽에 똑같이 맞춰 나누라는 뜻입니다. 사기처럼 드문 값을 맞히는 문제에서는 늘 붙입니다.


# %% [04-4] stratify=y 를 붙여 X_train · X_test · y_train · y_test 를 다시 나누고(random_state=42. 이 과목은 이제부터 이 나누기만
#    씁니다), 결정 나무(max_depth=5, random_state=42)를 공부시키십시오. 걸린 시간도 재 보십시오.
import time
from sklearn.tree import DecisionTreeClassifier
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y)
print("시험지 속 사기:", y_test.sum())
tree = DecisionTreeClassifier(max_depth=5, random_state=42)
t0 = time.time()
tree.fit(X_train, y_train)
print("학습 끝:", round(time.time() - t0, 1), "초")
# ── 결과 ──
# 시험지 속 사기: 98
# 학습 끝: 4.7 초
# → 몇 초 걸립니다(PC 마다 다릅니다). fit 은 아무것도 돌려주지 않는 것처럼 보이지만 tree 안에 질문 목록이 생겼습니다. 이 나누기(공부용 사기 394건, 시험용 98건)는
#   STEP 05 부터 모든 [준비] 셀에 들어 있습니다.


# %% [04-5] 시험지(X_test)의 답을 쓰게 하고, 앞 20개 답과 진짜 답(y_test)을 나란히 찍으십시오.
pred = tree.predict(X_test)
print("모델:", pred[:20])
print("진짜:", y_test.values[:20])
# ── 결과 ──
# 모델: [0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0]
# 진짜: [0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0]
# → 둘 다 전부 0 입니다. 시험지 앞쪽 20건이 모두 정상 거래여서 모델도 모두 0(정상)이라고 썼고, 전부 맞혔습니다.


# %% [04-6] 채점하십시오. 시험 56,962문제 중 몇 %를 맞혔습니까? (accuracy_score)
from sklearn.metrics import accuracy_score
acc = accuracy_score(y_test, pred)
print(f"정확도: {acc:.4%}")
# ── 결과 ──
# 정확도: 99.9456%
# → 99.95% 입니다. 학생들에게 이 모델을 써도 될지 물어보고 손을 들게 한 뒤, 답은 STEP 05 로 미룹니다.


# %% [04-7] 시험지의 첫 번째 거래 한 건만 골라 예측하십시오. 한 건이어도 표 모양(이중 대괄호)으로 넣습니다.
one = X_test.iloc[[0]]
print(one.shape)
print(tree.predict(one))
# ── 결과 ──
# (1, 30)
# [0]
# → (1, 30) 과 [0] 이 나옵니다. 모델은 늘 표를 받아 답 목록을 돌려줍니다. 파트 2 의 API 도 거래 한 건을 이 모양(1줄 × 30칸)으로 바꿔 모델에 넣습니다.


# %% [04-8] 일부러 틀려 보십시오. 대괄호를 하나만 써서 X_test.iloc[0] 을 바로 predict 에 넣어 보십시오.
tree.predict(X_test.iloc[0])
# ── 결과 ──
# (경고) UserWarning: X does not have valid feature names, but DecisionTreeClassifier was fitted with feature names
# (오류) ValueError: Expected a 2-dimensional container but got <class 'pandas.Series'> instead. Pass a DataFrame
#        containing a single row (i.e. single sample) or a single column (i.e. single feature) instead.
# → ValueError: Expected a 2-dimensional container but got <class 'pandas.Series'> 가 납니다. 2차원(표)이 와야 하는데
#   한 줄짜리(Series)가 왔다는 뜻입니다. 대괄호가 하나면 Series, 두 개면 표(DataFrame)입니다. 오류 문장 뒤쪽의 Pass a DataFrame
#   containing a single row 가 고치는 법(한 줄짜리 표로 넣기)입니다. 그 위의 UserWarning(칸 이름이 없다)도 같은 실수 때문에 함께 뜬 경고입니다.


# %% [04-9] 일부러 틀려 보십시오. 공부시키지 않은 새 결정 나무 new_tree 를 만들어 바로 predict 해 보십시오.
new_tree = DecisionTreeClassifier(max_depth=5)
new_tree.predict(X_test)
# ── 결과 ──
# (오류) NotFittedError: This DecisionTreeClassifier instance is not fitted yet. Call 'fit' with appropriate arguments
#        before using this estimator.
# → NotFittedError 가 납니다. 아직 fit 하지 않은 모델이라 예측할 수 없습니다. 파트 2 에서 저장된 모델 파일 대신 빈 모델을 불러왔을 때 이 오류를 다시 만납니다.
