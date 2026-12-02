# ==============================================================================
#  STEP 05  정확도의 함정: 아무것도 하지 않는 모델도 99.8%
#  C:\mlcamp\answer\s05_metrics.py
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

from sklearn.tree import DecisionTreeClassifier
tree = DecisionTreeClassifier(max_depth=5, random_state=42).fit(X_train, y_train)
pred_tree = tree.predict(X_test)                 # STEP 04 의 첫 모델과 같은 답안지
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [05-1] 무조건 가장 많은 답(정상)만 쓰는 모델 DummyClassifier(strategy="most_frequent") 를 공부시키고, 정확도를 재십시오.
from sklearn.dummy import DummyClassifier
from sklearn.metrics import accuracy_score
dummy = DummyClassifier(strategy="most_frequent")
dummy.fit(X_train, y_train)
pred_dummy = dummy.predict(X_test)
print(f"게으른 모델 정확도: {accuracy_score(y_test, pred_dummy):.4%}")
print(f"결정 나무 정확도  : {accuracy_score(y_test, pred_tree):.4%}")
# ── 결과 ──
# 게으른 모델 정확도: 99.8280%
# 결정 나무 정확도  : 99.9456%
# → 99.83% 와 99.95%, 0.12%p 차이입니다. 정확도만 보면 두 모델이 거의 같아 보입니다.


# %% [05-2] 게으른 모델과 결정 나무가 각각 "사기" 라고 답한 건수를 세십시오.
print("게으른 모델이 사기라고 한 건:", pred_dummy.sum())
print("결정 나무가 사기라고 한 건  :", pred_tree.sum())
# ── 결과 ──
# 게으른 모델이 사기라고 한 건: 0
# 결정 나무가 사기라고 한 건  : 85
# → 0건과 85건입니다. 게으른 모델은 한 건도 막지 않았습니다. 정확도 99.83% 는 사기 98건을 전부 통과시킨 결과입니다.


# %% [05-3] 결정 나무의 혼동 행렬을 찍으십시오. (confusion_matrix(진짜, 예측). 순서에 주의합니다)
from sklearn.metrics import confusion_matrix
cm = confusion_matrix(y_test, pred_tree)
print(cm)
# ── 결과 ──
# [[56855     9]
#  [   22    76]]
# → [[56855 9] [22 76]] 입니다. 칠판 그림과 같은 자리입니다. 왼쪽 아래 22 가 놓친 사기, 오른쪽 위 9 가 괜히 막은 정상 거래입니다.


# %% [05-4] 게으른 모델의 혼동 행렬도 찍으십시오.
print(confusion_matrix(y_test, pred_dummy))
# ── 결과 ──
# [[56864     0]
#  [   98     0]]
# → [[56864 0] [98 0]] 입니다. 오른쪽 칸(모델: 사기)이 모두 0 이고, 놓친 사기 98건이 왼쪽 아래에 모두 있습니다.


# %% [05-5] 결정 나무의 혼동 행렬 네 칸을 tn, fp, fn, tp 네 변수로 꺼내 한국어 이름과 함께 찍으십시오. (cm.ravel())
tn, fp, fn, tp = cm.ravel()
print("맞게 통과(TN):", tn)
print("괜히 막음(FP):", fp)
print("놓침(FN)     :", fn)
print("잡음(TP)     :", tp)
# ── 결과 ──
# 맞게 통과(TN): 56855
# 괜히 막음(FP): 9
# 놓침(FN)     : 22
# 잡음(TP)     : 76
# → ravel() 은 2 × 2 표를 한 줄로 펴 줍니다. 꺼내는 순서는 늘 tn, fp, fn, tp 로, 왼쪽 위부터 읽는 순서입니다.


# %% [05-6] 재현율을 손으로(tp ÷ (tp + fn)) 계산하고, recall_score 와 같은지 보십시오.
from sklearn.metrics import recall_score
print("손으로:", tp / (tp + fn))
print("함수로:", recall_score(y_test, pred_tree))
# ── 결과 ──
# 손으로: 0.7755102040816326
# 함수로: 0.7755102040816326
# → 0.7755 입니다. 사기 98건 중 76건을 잡았고, 열 건 중 두 건은 놓칩니다.


# %% [05-7] 정밀도를 손으로(tp ÷ (tp + fp)) 계산하고, precision_score 와 같은지 보십시오.
from sklearn.metrics import precision_score
print("손으로:", tp / (tp + fp))
print("함수로:", precision_score(y_test, pred_tree))
# ── 결과 ──
# 손으로: 0.8941176470588236
# 함수로: 0.8941176470588236
# → 0.8941 입니다. 사기라고 막은 85건 중 76건이 진짜 사기였습니다. 막은 거래 열 건 중 한 건은 정상 손님입니다.


# %% [05-8] F1 을 구하십시오. 그리고 게으른 모델의 재현율 · F1 도 구하십시오. (게으른 모델의 정밀도는 0 ÷ 0 이라 zero_division=0 을 붙입니다)
from sklearn.metrics import f1_score
print("결정 나무 F1     :", f1_score(y_test, pred_tree))
print("게으른 모델 재현율:", recall_score(y_test, pred_dummy))
print("게으른 모델 F1    :", f1_score(y_test, pred_dummy, zero_division=0))
# ── 결과 ──
# 결정 나무 F1     : 0.8306010928961749
# 게으른 모델 재현율: 0.0
# 게으른 모델 F1    : 0.0
# → 결정 나무 F1 은 0.83, 게으른 모델은 재현율과 F1 모두 0 입니다. 정확도에서는 안 보이던 두 모델의 차이가 숫자로 드러납니다. 이 과목에서는 모델을 비교할 때 정확도를
#   쓰지 않습니다.

# %% [05-8 바꿔 보기 ①] 게으른 모델의 정밀도를 zero_division 없이 구해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
print(precision_score(y_test, pred_dummy))
# ── 결과 ──
# 0.0
# (경고) UndefinedMetricWarning: Precision is ill-defined and being set to 0.0 due to no predicted samples. Use `zero_division` parameter to control this behavior.
# → 바꾸면 0.0 과 함께 UndefinedMetricWarning 경고가 뜹니다. 사기라고 한 것이 0건이라 정밀도의 분모가 0 이고, 계산할 수 없는 값을 0 으로 쳤다는
#   경고입니다. 경고는 오류와 달리 실행이 멈추지 않으므로 놓치지 않게 읽어야 합니다.


# %% [05-9] classification_report 로 한 번에 보십시오. target_names 로 0 · 1 에 이름을 붙이십시오.
from sklearn.metrics import classification_report
print(classification_report(y_test, pred_tree, target_names=["정상", "사기"], digits=4))
# ── 결과 ──
#               precision    recall  f1-score   support
#
#           정상     0.9996    0.9998    0.9997     56864
#           사기     0.8941    0.7755    0.8306        98
#
#     accuracy                         0.9995     56962
#    macro avg     0.9469    0.8877    0.9152     56962
# weighted avg     0.9994    0.9995    0.9994     56962
# → 사기 줄의 precision, recall, f1-score 가 05-6 ~ 05-8 과 같습니다. support 는 그 줄의 진짜 건수(56,864 · 98)입니다. 맨 아래
#   accuracy 줄은 이제 보지 않습니다.


# %% [05-10] 결정 나무가 놓친 사기(진짜 1 · 예측 0)의 결제 금액 합계와, 잡은 사기의 금액 합계를 구하십시오.
amt = X_test["Amount"]
missed = amt[(y_test == 1) & (pred_tree == 0)].sum()
caught = amt[(y_test == 1) & (pred_tree == 1)].sum()
print(f"놓친 사기 금액: {missed:,.2f}")
print(f"잡은 사기 금액: {caught:,.2f}")
# ── 결과 ──
# 놓친 사기 금액: 2,453.60
# 잡은 사기 금액: 8,191.33
# → 지표를 금액으로 바꾸면 업무 담당자와 이야기하기 쉬워집니다. "재현율 0.78" 보다 "놓친 22건이 얼마짜리였다" 가 더 잘 전달됩니다. 파트 3 의 모니터링 대시보드에도 이런
#   업무 숫자를 하나 넣습니다.
