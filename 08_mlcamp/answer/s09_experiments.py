# ==============================================================================
#  STEP 09  실험 노트: 어떤 설정이 가장 좋았나
#  C:\mlcamp\answer\s09_experiments.py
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


# %% [09-1] 실험 한 번을 하는 함수 run(params) 를 만드십시오. params(사전)로 랜덤 포레스트를 만들어 공부시키고, 설정 · 걸린 시간 · 재현율 · 정밀도 · F1 · AP
#    를 사전 하나로 돌려줍니다. n_jobs=-1 · random_state=42 는 늘 붙입니다.
import time
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import recall_score, precision_score, f1_score, average_precision_score
def run(params):
    model = RandomForestClassifier(n_jobs=-1, random_state=42, **params)
    t0 = time.time()
    model.fit(X_train, y_train)
    sec = round(time.time() - t0, 1)
    proba = model.predict_proba(X_test)[:, 1]
    pred = (proba >= 0.5).astype(int)
    return {"params": str(params), "학습초": sec,
            "재현율": round(recall_score(y_test, pred), 4),
            "정밀도": round(precision_score(y_test, pred), 4),
            "F1": round(f1_score(y_test, pred), 4),
            "AP": round(average_precision_score(y_test, proba), 4)}
print("run 준비 끝")
# ── 결과 ──
# run 준비 끝
# → params 앞에 별표 두 개를 붙이면 사전을 풀어서 이름=값 으로 넣습니다. run({"n_estimators": 50}) 은
#   RandomForestClassifier(n_estimators=50, ...) 과 같습니다. 설정을 받아 점수를 돌려주는 이 함수 모양은 파트 2 의 MLflow 실험 코드와
#   거의 같습니다.


# %% [09-2] 나무 50그루 · 깊이 12 로 실험 한 번을 하고 결과를 찍으십시오.
r1 = run({"n_estimators": 50, "max_depth": 12})
r1
# ── 결과 ──
# {'params': "{'n_estimators': 50, 'max_depth': 12}", '학습초': 31.5, '재현율': 0.8265, '정밀도': 0.931, 'F1': 0.8757, 'AP': 0.8695}
# → STEP 07 의 rf(100그루, 깊이 제한 없음)보다 훨씬 빠르고 점수는 거의 같거나 조금 낫습니다. 깊이를 제한하면 나무가 공부용 데이터를 덜 외워서 처음 보는 거래를 더 잘
#   맞히기도 합니다.


# %% [09-3] 설정 세 개를 더 실험하고(100그루 · 100그루 깊이 8 · 100그루 깊이 12 + balanced), 09-2 와 합쳐 F1 이 높은 순서로 한 표를 만드십시오.
grid = [{"n_estimators": 100},
        {"n_estimators": 100, "max_depth": 8},
        {"n_estimators": 100, "max_depth": 12, "class_weight": "balanced"}]
results = [r1] + [run(p) for p in grid]
exp = pd.DataFrame(results).sort_values("F1", ascending=False)
exp
# ── 결과 ──
#                                               params   학습초     재현율     정밀도      F1      AP
# 0              {'n_estimators': 50, 'max_depth': 12}  31.5  0.8265  0.9310  0.8757  0.8695
# 1                              {'n_estimators': 100}  87.3  0.8163  0.9412  0.8743  0.8734
# 2              {'n_estimators': 100, 'max_depth': 8}  42.0  0.7857  0.9506  0.8603  0.8586
# 3  {'n_estimators': 100, 'max_depth': 12, 'class_...  30.9  0.8265  0.7168  0.7678  0.8236
# → F1 이 거의 같은 설정이 두세 개 있습니다. 이럴 때는 빠르고 작은 모델을 고릅니다. 예측도 빠르고, 파일도 작고, 파트 3 에서 다시 학습할 때 시간도 덜 듭니다. 이 과목의
#   최종 모델은 50그루 · 깊이 12 입니다.


# %% [09-4] 실험 시각 칸을 붙여 logs\experiments.csv 에 덧붙여 저장하고(파일이 없을 때만 머리줄), 다시 읽어 몇 줄인지 찍으십시오.
from datetime import datetime
os.makedirs("logs", exist_ok=True)
path = "logs/experiments.csv"
exp["실험시각"] = datetime.now().strftime("%Y-%m-%d %H:%M")
exp.to_csv(path, mode="a", header=not os.path.exists(path), index=False, encoding="utf-8-sig")
print(len(pd.read_csv(path)), "줄")
# ── 결과 ──
# 4 줄
# → 처음 실행하면 4줄입니다. 셀을 다시 실행하면 8줄, 12줄로 늘어납니다. 같은 실험이 두 번 적혀도 막아 주는 장치가 없습니다. encoding="utf-8-sig" 는 엑셀로
#   열었을 때 한글이 깨지지 않게 해 줍니다.


# %% [09-5] 09-2 와 똑같은 설정으로 다시 실험해 숫자가 완전히 같은지 보십시오.
r1_again = run({"n_estimators": 50, "max_depth": 12})
print(r1["F1"], r1_again["F1"], r1["AP"], r1_again["AP"])
# ── 결과 ──
# 0.8757 0.8757 0.8695 0.8695
# → 숫자가 같습니다. random_state=42 로 무작위의 출발점을 고정했기 때문입니다. 같은 데이터, 같은 코드, 같은 설정으로 학습하면 같은 모델이 나와야 합니다. 이것을
#   재현성이라고 하며, MLOps 에서 가장 먼저 지켜야 할 조건입니다.

# %% [09-5 바꿔 보기 ①] run 함수 안의 random_state=42 를 빼고(None) 같은 설정으로 두 번 실험해 F1 을 비교해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
def run_free(params):
    m = RandomForestClassifier(n_jobs=-1, **params).fit(X_train, y_train)
    return round(f1_score(y_test, m.predict(X_test)), 4)
print(run_free({"n_estimators": 50, "max_depth": 12}), run_free({"n_estimators": 50, "max_depth": 12}))
# ── 결과 ──
# 0.8743 0.8667
# → 바꾸면 두 숫자가 조금씩 다르게 나옵니다(같게 나올 때도 있습니다). 나무마다 데이터를 뽑는 무작위 값이 매번 달라지기 때문입니다. 점수가 0.01 좋아졌을 때 그것이 설정
#   덕분인지 우연인지 구분하려면 random_state 를 고정해야 합니다.


# %% [09-6] 질문에 주석으로 답하십시오. "F1 이 가장 높았던 실험의 모델 파일은 어디 있나요?" 그리고 experiments.csv 에 빠져 있는 것을 네 가지 적으십시오.
# 모델 파일: 없다. run() 안의 model 은 함수가 끝나면 사라졌다.
# experiments.csv 에 빠진 것 네 가지
#  1) 그 모델 파일 자체 (다시 꺼내 쓸 수 없다)
#  2) 어떤 데이터로 학습했는지 (creditcard.csv 가 바뀌면 같은 숫자를 못 낸다)
#  3) 어떤 코드였는지 (run 함수를 고치면 예전 실험과 비교가 안 된다)
#  4) 누가, 어느 PC 에서, 어떤 패키지 버전으로 돌렸는지
print("이 네 가지를 자동으로 남겨 주는 것이 파트 2 의 MLflow")
# ── 결과 ──
# 이 네 가지를 자동으로 남겨 주는 것이 파트 2 의 MLflow
# → 정답은 주석입니다. 학생마다 다른 답이 나와도 됩니다. "같은 실험이 두 번 적힌다", "그래프가 남지 않는다" 도 맞는 답입니다. 이 질문으로 파트 2 를 시작하므로 칠판에 적어
#   두고 파트 2 첫 시간에 다시 꺼냅니다.
