# ==============================================================================
#  STEP 07  랜덤 포레스트: 나무 백 그루의 다수결
#  C:\mlcamp\answer\s07_forest.py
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


# %% [07-1] 랜덤 포레스트(n_estimators=100, n_jobs=-1, random_state=42)를 공부시키고 걸린 시간을 재십시오.
import time
from sklearn.ensemble import RandomForestClassifier
rf = RandomForestClassifier(n_estimators=100, n_jobs=-1, random_state=42)
t0 = time.time()
rf.fit(X_train, y_train)
print("학습:", round(time.time() - t0, 1), "초")
# ── 결과 ──
# 학습: 89.3 초
# → 작성 환경(CPU 2개)에서 약 1분 30초, 학생 노트북(CPU 4 ~ 8개)에서는 20초 ~ 1분입니다. 결정 나무 하나가 몇 초였으니 백 그루는 그만큼 오래 걸립니다. 학습
#   시간도 모델을 고를 때 함께 봐야 하는 숫자입니다(STEP 09).


# %% [07-2] 시험지를 풀게 하고 혼동 행렬을 찍으십시오.
from sklearn.metrics import confusion_matrix
pred_rf = rf.predict(X_test)
print(confusion_matrix(y_test, pred_rf))
# ── 결과 ──
# [[56859     5]
#  [   18    80]]
# → 놓친 사기(왼쪽 아래)가 결정 나무의 22건보다 줄었고, 괜히 막은 정상(오른쪽 위)도 줄었습니다. 두 가지 실수가 함께 줄었습니다.


# %% [07-3] 점수표를 만드는 함수 score(name, pred) 를 만드십시오. 이름 · 재현율 · 정밀도 · F1 · 놓친 사기 건수를 사전으로 돌려줍니다. rf 로 시험해 보십시오.
from sklearn.metrics import recall_score, precision_score, f1_score
def score(name, pred):
    return {"모델": name,
            "재현율": round(recall_score(y_test, pred), 4),
            "정밀도": round(precision_score(y_test, pred), 4),
            "F1": round(f1_score(y_test, pred), 4),
            "놓친 사기": int(((y_test == 1) & (pred == 0)).sum())}
score("랜덤 포레스트", pred_rf)
# ── 결과 ──
# {'모델': '랜덤 포레스트', '재현율': 0.8163, '정밀도': 0.9412, 'F1': 0.8743, '놓친 사기': 18}
# → 함수로 만들어 두면 모델이 몇 개든 같은 기준으로 잴 수 있습니다. 같은 기준으로 재고 기록하는 습관이 STEP 09 의 실험 노트와 파트 2 의 MLflow 로 이어집니다.


# %% [07-4] 결정 나무(max_depth=5)와 로지스틱 회귀 파이프라인을 다시 만들어 공부시키고, 세 모델의 점수표를 한 표(DataFrame)로 보십시오.
from sklearn.tree import DecisionTreeClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression
tree = DecisionTreeClassifier(max_depth=5, random_state=42).fit(X_train, y_train)
pipe = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000)).fit(X_train, y_train)
board = pd.DataFrame([score("결정 나무", tree.predict(X_test)),
                      score("로지스틱 회귀", pipe.predict(X_test)),
                      score("랜덤 포레스트", pred_rf)])
board
# ── 결과 ──
#         모델     재현율     정밀도      F1  놓친 사기
# 0    결정 나무  0.7755  0.8941  0.8306     22
# 1  로지스틱 회귀  0.6327  0.8267  0.7168     36
# 2  랜덤 포레스트  0.8163  0.9412  0.8743     18
# → 랜덤 포레스트가 재현율, 정밀도, F1 모두 가장 좋습니다. 이 과목은 이제부터 랜덤 포레스트를 씁니다.


# %% [07-5] rf 안에 나무가 몇 그루인지, 첫 번째 나무의 깊이(질문 단계 수)는 몇인지 찍으십시오. (rf.estimators_ · get_depth())
print("나무 수:", len(rf.estimators_))
print("첫 나무 깊이:", rf.estimators_[0].get_depth())
print("다섯 그루 깊이:", [t.get_depth() for t in rf.estimators_[:5]])
# ── 결과 ──
# 나무 수: 100
# 첫 나무 깊이: 20
# 다섯 그루 깊이: [20, 22, 25, 20, 24]
# → 깊이 제한(max_depth)을 주지 않아서 나무마다 수십 단계까지 내려갑니다. 그루마다 깊이가 다른 것은 데이터를 다르게 뽑아 줬기 때문입니다. 깊은 나무 백 그루를 저장하면
#   파일도 커집니다(STEP 10).


# %% [07-6] rf 가 중요하게 본 칸 열 개를 순서대로 찍으십시오. (feature_importances_ 를 칸 이름이 붙은 Series 로)
imp = pd.Series(rf.feature_importances_, index=X_train.columns).sort_values(ascending=False)
imp.head(10).round(4)
# ── 결과 ──
# V17    0.1703
# V14    0.1364
# V12    0.1333
# V10    0.0741
# V16    0.0718
# V11    0.0453
# V9     0.0311
# V4     0.0305
# V18    0.0282
# V7     0.0246
# dtype: float64
# → V17, V14, V12, V10 같은 칸이 위에 옵니다. 다 더하면 1 이 되고, 나무들이 질문할 때 각 칸이 도움이 된 몫을 나타냅니다. 06-7 의 로지스틱 회귀 가중치
#   순위와 겹치는 칸이 많습니다.


# %% [07-7] 중요한 칸 열 개를 가로 막대그래프로 그리십시오. 가장 중요한 칸이 맨 위에 오게.
imp.head(10).sort_values().plot(kind="barh", title="랜덤 포레스트가 많이 본 칸 10개")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → 가로 막대는 칸 이름이 길 때 보기 편합니다. barh 는 아래에서부터 그리기 때문에, sort_values() 로 작은 값부터 넣어야 큰 값이 맨 위에 옵니다.


# %% [07-8] 나무를 10그루만 키운 rf10 을 만들어 시간과 점수를 07-1 · 07-3 과 비교하십시오.
rf10 = RandomForestClassifier(n_estimators=10, n_jobs=-1, random_state=42)
t0 = time.time()
rf10.fit(X_train, y_train)
print("학습:", round(time.time() - t0, 1), "초")
score("나무 10그루", rf10.predict(X_test))
# ── 결과 ──
# 학습: 8.7 초
# {'모델': '나무 10그루', '재현율': 0.7959, '정밀도': 0.9398, 'F1': 0.8619, '놓친 사기': 20}
# → 학습은 열 배 가까이 빨라지고 점수는 조금만 떨어집니다. 점수가 조금 좋고 느린 모델과, 조금 덜 좋고 빠른 모델 중 무엇을 쓸지는 서비스 조건에 따라 정합니다. 그래서 실험할 때
#   점수와 시간을 함께 기록합니다(STEP 09).
