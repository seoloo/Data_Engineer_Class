# ==============================================================================
#  STEP 06  칸마다 단위가 다르다: 스케일과 로지스틱 회귀 · 파이프라인
#  C:\mlcamp\answer\s06_scale_pipe.py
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
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98


# %% [06-1] X_train 의 Time · V1 · V14 · Amount 네 칸만 골라 평균과 표준편차(std)를 보십시오.
X_train[["Time", "V1", "V14", "Amount"]].agg(["mean", "std"]).round(2)
# ── 결과 ──
#           Time    V1   V14  Amount
# mean  94885.09  0.00 -0.00   88.18
# std   47488.42  1.96  0.96  250.72
# → Time 의 퍼짐은 약 47,500 이고 V 칸들은 1 ~ 2 입니다. 몇만 배 차이가 납니다.


# %% [06-2] 스케일 없이 로지스틱 회귀(max_iter=1000)를 공부시키고, 재현율과 정밀도를 재십시오.
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import recall_score, precision_score
import time
lr_raw = LogisticRegression(max_iter=1000)
t0 = time.time()
lr_raw.fit(X_train, y_train)
print("학습:", round(time.time() - t0, 1), "초")
p = lr_raw.predict(X_test)
print("재현율:", round(recall_score(y_test, p), 4), "· 정밀도:", round(precision_score(y_test, p), 4))
# ── 결과 ──
# 학습: 11.1 초
# 재현율: 0.6735 · 정밀도: 0.7952
# (경고) ConvergenceWarning: lbfgs failed to converge after 1000 iteration(s) (status=1):
# → 걸린 시간과 주황색 ConvergenceWarning 을 봅니다. 1,000번을 반복해도 답을 다 찾지 못하고 멈췄다는 뜻입니다. 경고 문장 안에 고치는 법(scale the
#   data, 데이터를 스케일하라)이 적혀 있습니다. 점수는 나왔지만 학습이 덜 끝난 상태의 점수라서 PC 나 버전이 바뀌면 달라질 수 있습니다.


# %% [06-3] StandardScaler 를 X_train 으로만 fit 하고, X_train · X_test 를 둘 다 transform 하십시오. 바뀐 X_train 의 앞 네 칸 평균 ·
#    표준편차를 보십시오.
from sklearn.preprocessing import StandardScaler
scaler = StandardScaler()
scaler.fit(X_train)
X_train_s = scaler.transform(X_train)
X_test_s = scaler.transform(X_test)
print("평균:", X_train_s[:, :4].mean(axis=0).round(3))
print("퍼짐:", X_train_s[:, :4].std(axis=0).round(3))
# ── 결과 ──
# 평균: [-0. -0. -0.  0.]
# 퍼짐: [1. 1. 1. 1.]
# → 평균 0, 퍼짐 1 이 됐습니다. transform 의 결과는 칸 이름이 없는 숫자 배열(numpy)이라서 [:, :4] 로 자릅니다.


# %% [06-4] 스케일한 데이터로 로지스틱 회귀를 다시 공부시키고, 재현율과 정밀도를 06-2 와 비교하십시오.
lr = LogisticRegression(max_iter=1000)
t0 = time.time()
lr.fit(X_train_s, y_train)
print("학습:", round(time.time() - t0, 1), "초")
p = lr.predict(X_test_s)
print("사기라고 한 건:", p.sum())
print("재현율:", round(recall_score(y_test, p), 4), "· 정밀도:", round(precision_score(y_test, p), 4))
# ── 결과 ──
# 학습: 0.3 초
# 사기라고 한 건: 75
# 재현율: 0.6327 · 정밀도: 0.8267
# → 학습 시간이 수십 분의 일로 줄고 경고가 사라졌습니다. 재현율은 06-2 보다 낮게 나왔지만, 06-2 는 학습이 덜 끝난 점수라 비교 기준으로 삼지 않습니다. 끝까지 학습된
#   로지스틱 회귀의 재현율은 0.63 으로 결정 나무(0.78)보다 낮습니다. 문제에 따라 잘 맞는 모델이 다릅니다.


# %% [06-5] 일부러 틀려 보십시오. 스케일한 데이터로 공부한 lr 에 스케일하지 않은 X_test 를 넣고 사기라고 한 건수를 세십시오.
p_wrong = lr.predict(X_test)
print("사기라고 한 건:", p_wrong.sum())
# ── 결과 ──
# 사기라고 한 건: 20
# (경고) UserWarning: X has feature names, but LogisticRegression was fitted without feature names
# → 오류 없이 다른 답이 나옵니다. 06-4 에서 75건이던 것이 20건으로 바뀌었고, 칸 이름 경고만 하나 뜹니다. 서비스에서 스케일러를 빠뜨리면 이렇게 됩니다. 오류가 나지
#   않으므로 알아채기 어렵습니다. 다음 문제의 파이프라인으로 이 실수를 막습니다.


# %% [06-6] make_pipeline 으로 스케일러와 로지스틱 회귀를 묶고, 원래 X_train · X_test 로 바로 fit · predict 하십시오. 재현율이 06-4 와 같은지
#    보십시오.
from sklearn.pipeline import make_pipeline
pipe = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
pipe.fit(X_train, y_train)
p = pipe.predict(X_test)
print("재현율:", round(recall_score(y_test, p), 4), "· 정밀도:", round(precision_score(y_test, p), 4))
pipe
# ── 결과 ──
# 재현율: 0.6327 · 정밀도: 0.8267
# Pipeline(steps=[('standardscaler', StandardScaler()),
#                 ('logisticregression', LogisticRegression(max_iter=1000))])
# → 06-4 와 같은 숫자입니다. 파이프라인은 fit 할 때 스케일러를 X_train 으로만 맞추고, predict 할 때 자동으로 transform 합니다. 06-5 같은 실수가
#   생기지 않습니다.


# %% [06-7] 파이프라인 안의 두 칸을 꺼내 보십시오. 스케일러가 기억하는 Amount 의 평균과, 로지스틱 회귀의 가중치가 가장 큰(절댓값) 칸 다섯 개.
sc, model = pipe[0], pipe[-1]
print("스케일러가 기억한 Amount 평균:", round(sc.mean_[list(X_train.columns).index("Amount")], 2))
w = pd.Series(model.coef_[0], index=X_train.columns)
print(w.abs().sort_values(ascending=False).head(5).round(3))
# ── 결과 ──
# 스케일러가 기억한 Amount 평균: 88.18
# V4     0.925
# V10    0.668
# V14    0.616
# V13    0.435
# V22    0.420
# dtype: float64
# → 파이프라인 안에 X_train 의 평균이 저장되어 있습니다. 모델 파일을 저장하면 이 숫자도 함께 저장됩니다. 가중치가 큰 칸(V14, V4 등)이 이 모델이 많이 참고하는
#   단서입니다.
